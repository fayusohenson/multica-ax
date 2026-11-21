package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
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

// handleCrash repairs a crashed task and retries the run's turn at most once;
// the retry budget is durable, so a second crash across restarts fails the
// run. AX cannot revert a crashed task, so the repair deletes and recreates
// it, and the retry starts a fresh provider session in a fresh workspace. It
// is a no-op when the task is not crashed.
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

	profileName, profile, binding, live, err := o.resolveProfile(r.AgentID)
	if err != nil {
		return err
	}
	shape, envWarnings, err := taskShapeFor(live, profileName)
	if err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	rules, err := o.deriveGatewayRules(ctx, r.ActorName, profileName, profile, binding, r.AgentID)
	if err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	if err := o.createAndResumeTask(ctx, r.ActorName, task, shape, rules); err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}

	// The turn outcome (or cancellation) is already durable; reconciliation
	// finishes or tears it down without replaying the turn.
	if r.Status == statusFinalizing || r.Status == statusCancelled {
		return nil
	}

	retries, err := o.bumpCrashRetries(ctx, r.ID)
	if err != nil {
		return err
	}
	r.CrashRetries = retries
	if retries > 1 {
		return o.failCrashedRun(ctx, r,
			"task crashed again after a crash retry",
			"run failed after the task crashed again")
	}

	sess, err := o.startRetrySession(ctx, r, task, profileName, profile)
	if err != nil {
		// An interrupted bootstrap turn was already torn down.
		if isRemoteTermination(err) {
			return err
		}
		return o.failCrashedRun(ctx, r,
			"provider session unavailable after crash",
			"run failed after the task crashed because its provider session was lost")
	}
	defer func() { _ = sess.Close(ctx) }()

	// Bound the retry stream to the session's current end so earlier events
	// are not replayed into the retry's transcripts.
	latest, err := sess.LatestEventID(ctx)
	if err != nil {
		return o.failCrashedRun(ctx, r,
			"provider event baseline unavailable after crash",
			"run failed after the task crashed because its event baseline was lost")
	}
	if baseline := maxCursor(r.EventCursor, latest); baseline != r.EventCursor {
		if err := o.setEventCursor(ctx, r, baseline); err != nil {
			return o.failCrashRecovery(ctx, r,
				fmt.Errorf("orchestrator: persist crash-retry baseline for run %q: %w", r.ID, err))
		}
	}

	// Without the task credential, image attachments degrade to unavailable.
	if err := o.submitTurn(ctx, r, sess, o.fullTurnPrompt(ctx, profile, task, envWarnings)); err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}

	turn := &turnState{Cursor: r.EventCursor}
	if err := o.streamLoop(ctx, r, sess, turn); err != nil {
		if isRemoteTermination(err) {
			return err
		}
		return o.failCrashRecovery(ctx, r, err)
	}
	if err := o.finalizeRecovered(ctx, r, task, sess, turn); err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}
	return nil
}

// failCrashRecovery terminally fails a run whose crash retry failed.
func (o *Orchestrator) failCrashRecovery(ctx context.Context, r *journal.Run, cause error) error {
	return o.failWithCause(ctx, r, cause,
		"run could not be recovered after a crash",
		"run failed while recovering from a crash", "crash-recovery")
}

// failCrashedRun terminally fails a run whose crash could not be recovered.
func (o *Orchestrator) failCrashedRun(ctx context.Context, r *journal.Run, reason, notice string) error {
	return o.failReconciledRun(ctx, r, reason, notice, "crash-failed")
}

// startRetrySession starts a fresh provider session for a crash retry and
// bootstraps the workspace when the run has a repository not yet cloned.
func (o *Orchestrator) startRetrySession(ctx context.Context, r *journal.Run, task multicaclient.Task, profileName string, profile config.Profile) (provider.Session, error) {
	prov, err := o.providerFor(profileName, r.ActorName)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: provider for profile %q: %w", profileName, err)
	}
	sess, err := o.startOnNewTask(ctx, prov, sessionOpts(profile, ""), r.ActorName)
	if err != nil {
		return nil, err
	}

	// A new session restarts event numbering, so the crashed session's
	// cursor would make every retried event look like a replay.
	sessionID := sess.SessionID()
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.ProviderSessionID = sessionID
		rr.EventCursor = ""
		return nil
	}); err != nil {
		_ = sess.Close(ctx)
		return nil, fmt.Errorf("orchestrator: persist crash-retry session for run %q: %w", r.ID, err)
	}
	r.ProviderSessionID = sessionID
	r.EventCursor = ""

	if task.RepoURL == "" || r.BootstrapDone {
		return sess, nil
	}
	if err := o.bootstrapWorkspace(ctx, r, sess, task); err != nil {
		_ = sess.Close(ctx)
		return nil, err
	}
	return sess, nil
}

func (o *Orchestrator) bumpCrashRetries(ctx context.Context, runID string) (int, error) {
	var retries int
	if err := o.store.UpdateRun(ctx, runID, func(rr *journal.Run) error {
		rr.CrashRetries++
		retries = rr.CrashRetries
		return nil
	}); err != nil {
		return 0, fmt.Errorf("orchestrator: record crash retry for run %q: %w", runID, err)
	}
	return retries, nil
}
