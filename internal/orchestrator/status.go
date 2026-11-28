package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

const (
	// defaultStatusPollInterval is how often a streaming run asks Multica
	// whether its task was cancelled, deleted or ended server-side.
	defaultStatusPollInterval = 2 * time.Second
	// statusPollTimeout keeps a hung Multica server from stalling the event
	// loop.
	statusPollTimeout = 10 * time.Second
	// remoteTeardownTimeout bounds the detached teardown of a remotely
	// terminated run.
	remoteTeardownTimeout = 30 * time.Second
)

// Remote termination sentinels: Multica already ended the task, so it must
// never be reported again via FailTask.
var (
	errRunCancelled = errors.New("orchestrator: run cancelled by Multica")
	errRunStopped   = errors.New("orchestrator: run ended by Multica")
	errTaskDeleted  = errors.New("orchestrator: task deleted on Multica")
)

func isRemoteTermination(err error) bool {
	return errors.Is(err, errRunCancelled) ||
		errors.Is(err, errRunStopped) ||
		errors.Is(err, errTaskDeleted)
}

func (o *Orchestrator) taskStatus(ctx context.Context, taskID string) (string, error) {
	pctx, cancel := context.WithTimeout(ctx, statusPollTimeout)
	defer cancel()
	return o.multica.TaskStatus(pctx, taskID)
}

// remoteEnd maps a task status poll to the remote termination it reports,
// if any, and whether that termination acknowledges a cancel. A 404 means
// the task was deleted; any other poll error reports none.
func remoteEnd(status string, pollErr error) (ack bool, cause error) {
	switch {
	case pollErr != nil && multicaclient.IsNotFound(pollErr):
		return false, errTaskDeleted
	case pollErr != nil:
		return false, nil
	case status == multicaclient.TaskCancelled:
		return true, errRunCancelled
	case status == multicaclient.TaskFailed, status == multicaclient.TaskCompleted:
		return false, errRunStopped
	}
	return false, nil
}

// checkTaskStatus polls Multica once and tears the run down when Multica
// cancelled, deleted or ended the task, returning the matching termination
// sentinel. A failed poll is transient: the run deadline still bounds the
// run.
func (o *Orchestrator) checkTaskStatus(ctx context.Context, r *journal.Run, sess Session) error {
	status, err := o.taskStatus(ctx, r.ID)
	if ack, cause := remoteEnd(status, err); cause != nil {
		return o.finishRemoteRun(ctx, r, sess, cause, ack)
	}
	if err != nil {
		o.logger.Debug("task status poll failed", "run", r.ID, "error", err)
	}
	return nil
}

// handleInterruptedTurn tears down a run whose provider turn was interrupted
// (user, shutdown, superseded, inactivity) as a cancellation. The cancel is
// acknowledged only when Multica already reports the task cancelled; while
// Multica reports it running, the task is failed so it does not hang. When the
// poll fails, both are tried: upstream /fail only moves a non-terminal task
// and /cancel-ack only writes for a cancelled one, so at most one lands.
func (o *Orchestrator) handleInterruptedTurn(ctx context.Context, r *journal.Run, sess Session) error {
	status, err := o.taskStatus(ctx, r.ID)
	if ack, cause := remoteEnd(status, err); cause != nil {
		return o.finishRemoteRun(ctx, r, sess, cause, ack)
	}
	cause := o.finishRemoteRun(ctx, r, sess, errRunCancelled, false)
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), remoteTeardownTimeout)
	defer cancel()
	if ferr := o.multica.FailTask(fctx, runTask(r), "turn interrupted inside the sandbox"); ferr != nil {
		o.logger.Warn("report interrupted turn failed", "run", r.ID, "error", ferr)
	}
	if err != nil {
		if aerr := o.multica.CancelAck(fctx, runTask(r)); aerr != nil {
			o.logger.Warn("cancel acknowledgement failed", "run", r.ID, "error", aerr)
		}
	}
	return cause
}

// finishRemoteRun applies a remote termination: abort the provider turn,
// persist cancelled (or failed for a server-side end), acknowledge the cancel
// when ack is set, then suspend the task, or delete it when Multica deleted
// the task. Teardown after the journal write is best-effort; it returns cause.
func (o *Orchestrator) finishRemoteRun(ctx context.Context, r *journal.Run, sess Session, cause error, ack bool) error {
	tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), remoteTeardownTimeout)
	defer cancel()

	if sess != nil {
		if err := sess.Abort(tctx); err != nil {
			o.logger.Warn("abort after remote task termination failed", "run", r.ID, "error", err)
		}
	}

	next := statusCancelled
	if errors.Is(cause, errRunStopped) {
		next = statusFailed
	}
	transitioned := false
	if err := o.update(tctx, r, func(rr *journal.Run) error {
		if isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = next
		rr.PendingSubmit = nil
		transitioned = true
		return nil
	}); err != nil {
		return errors.Join(cause,
			fmt.Errorf("orchestrator: record remote termination of run %q: %w", r.ID, err))
	}
	if !transitioned {
		// A concurrent cancel or finalize owns the teardown.
		return cause
	}
	o.metrics.IncRunState(string(next))
	o.reportUsage(tctx, r)

	if ack {
		if err := o.multica.CancelAck(tctx, runTask(r)); err != nil {
			o.logger.Warn("cancel acknowledgement failed", "run", r.ID, "error", err)
		}
	}

	if !errors.Is(cause, errTaskDeleted) {
		o.suspendAndTouch(tctx, r)
		return cause
	}
	// A deleted Multica task has no owner for partial work.
	if r.ActorName != "" {
		if err := o.removeTask(tctx, r.ActorName); err != nil {
			o.logger.Warn("delete task after task deletion failed", "run", r.ID, "error", err)
		}
	}
	return cause
}
