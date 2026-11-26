package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// waitForTerminalFor waits at most wait for the provider stream to report a
// terminal event. A closed stream also counts: there is no separate idle
// event, so an aborted turn whose stream closed will not report again.
func (o *Orchestrator) waitForTerminalFor(ctx context.Context, sess provider.Session, cursor string, wait time.Duration) error {
	wctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	events, err := sess.Events(wctx, cursor)
	if err != nil {
		return fmt.Errorf("orchestrator: wait for cancelled turn: %w", err)
	}
	for {
		select {
		case <-wctx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errors.New("orchestrator: cancelled turn did not settle before the wait timeout")
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			switch ev.Kind {
			case provider.EventError, provider.EventTurnEnd:
				return nil
			}
		}
	}
}

// handleCrash repairs a task whose sandbox crashed while the bridge was down.
// AX cannot revert a crashed task, so it is deleted. A run whose outcome (or
// cancellation) is durable gets the task recreated for reconciliation; any
// other run fails, since a restart has no task credential to retry its turn
// with and Multica must trigger it again. It is a no-op when the task is not
// crashed.
func (o *Orchestrator) handleCrash(ctx context.Context, r *journal.Run) error {
	if r.ActorName == "" {
		return nil
	}
	t, err := o.ax.GetTask(ctx, o.axAtespace(), r.ActorName)
	if errors.Is(err, ax.ErrNotFound) {
		// The next claim's ensure recreates it.
		return nil
	}
	if err != nil {
		return fmt.Errorf("orchestrator: task %q state for crash recovery: %w", r.ActorName, err)
	}
	if !isCrashedTask(t) {
		return nil
	}

	task, err := taskFromRun(r)
	if err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	if err := o.deleteTaskAndGateway(ctx, r.ActorName); err != nil {
		return err
	}
	if r.Status != statusFinalizing && r.Status != statusCancelled {
		return o.failCrashedRun(ctx, r,
			"task crashed while the bridge was down; trigger it again",
			"run failed because its task crashed while the bridge was down; trigger it again")
	}

	// The run keeps the profile it resolved at claim time.
	live := o.liveConfig()
	profile, ok := live.Profiles[r.Profile]
	if !ok {
		return o.failCrashRecovery(ctx, r, fmt.Errorf("orchestrator: profile %q of run %q is not configured", r.Profile, r.ID))
	}
	rules, err := o.deriveGatewayRules(ctx, r.ActorName, r.Profile, profile, live.Bindings[r.AgentID], r.AgentID)
	if err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	shape, _, err := taskShapeFor(live, r.Profile, rules)
	if err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	if err := o.createAndResumeTask(ctx, r.ActorName, task, shape, rules); err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	return nil
}

// failCrashRecovery terminally fails a run whose crash repair failed.
func (o *Orchestrator) failCrashRecovery(ctx context.Context, r *journal.Run, cause error) error {
	return o.failWithCause(ctx, r, cause,
		"run could not be recovered after a crash",
		"run failed while recovering from a crash", "crash-recovery")
}

// failCrashedRun terminally fails a run whose crash could not be recovered.
func (o *Orchestrator) failCrashedRun(ctx context.Context, r *journal.Run, reason, notice string) error {
	return o.failReconciledRun(ctx, r, reason, notice, "crash-failed")
}
