package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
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

// checkTaskStatus polls Multica once and tears the run down when Multica
// cancelled, deleted or ended the task, returning the matching termination sentinel. A failed
// poll is transient (the run deadline still bounds the run); a 404 means the
// task was deleted.
func (o *Orchestrator) checkTaskStatus(ctx context.Context, r *journal.Run, sess provider.Session) error {
	status, err := o.taskStatus(ctx, r.TaskID)
	switch {
	case err != nil && multicaclient.IsNotFound(err):
		return o.finishRemoteRun(ctx, r, sess, errTaskDeleted, false)
	case err != nil:
		o.logger.Debug("task status poll failed", "run", r.ID, "error", err)
		return nil
	}
	switch status {
	case "cancelled":
		return o.finishRemoteRun(ctx, r, sess, errRunCancelled, true)
	case "failed", "completed":
		return o.finishRemoteRun(ctx, r, sess, errRunStopped, false)
	}
	return nil
}

// handleInterruptedTurn tears down a run whose provider turn was interrupted
// (user, shutdown, superseded, inactivity) as a cancellation. The cancel is
// acknowledged only when Multica already reports the task cancelled; while
// Multica reports it running, the task is failed so it does not hang.
func (o *Orchestrator) handleInterruptedTurn(ctx context.Context, r *journal.Run, sess provider.Session) error {
	status, err := o.taskStatus(ctx, r.TaskID)
	switch {
	case err != nil && multicaclient.IsNotFound(err):
		return o.finishRemoteRun(ctx, r, sess, errTaskDeleted, false)
	case err == nil && status == "cancelled":
		return o.finishRemoteRun(ctx, r, sess, errRunCancelled, true)
	case err == nil && (status == "failed" || status == "completed"):
		return o.finishRemoteRun(ctx, r, sess, errRunStopped, false)
	case err != nil:
		return o.finishRemoteRun(ctx, r, sess, errRunCancelled, false)
	default:
		cause := o.finishRemoteRun(ctx, r, sess, errRunCancelled, false)
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), remoteTeardownTimeout)
		defer cancel()
		if err := o.multica.FailTask(fctx, runTask(r), "turn interrupted inside the sandbox"); err != nil {
			o.logger.Warn("report interrupted turn failed", "run", r.ID, "error", err)
		}
		return cause
	}
}

// finishRemoteRun applies a remote termination: abort the provider turn,
// persist cancelled (or failed for a server-side end), acknowledge the cancel
// when ack is set, then suspend the task, or delete it when Multica deleted
// the task. Teardown after the journal write is best-effort; it returns cause.
func (o *Orchestrator) finishRemoteRun(ctx context.Context, r *journal.Run, sess provider.Session, cause error, ack bool) error {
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
	var usage []provider.Usage
	var usageReported bool
	if err := o.store.UpdateRun(tctx, r.ID, func(rr *journal.Run) error {
		if isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = next
		rr.PendingSubmit = nil
		transitioned = true
		usage, usageReported = rr.Usage, rr.UsageReported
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
	r.Status = next
	r.PendingSubmit = nil
	r.Usage, r.UsageReported = usage, usageReported
	o.reportUsage(tctx, r, runTask(r), usage)

	if ack {
		if err := o.multica.CancelAck(tctx, runTask(r)); err != nil {
			o.logger.Warn("cancel acknowledgement failed", "run", r.ID, "error", err)
		}
	}

	if !errors.Is(cause, errTaskDeleted) {
		o.suspendAndTouch(tctx, r)
		return cause
	}
	if r.ActorName == "" {
		return cause
	}
	// A deleted Multica task has no owner for partial work.
	if err := o.deleteTaskAndGateway(tctx, r.ActorName); err != nil {
		// Keep the activity row so the TTL reaper can retry.
		o.logger.Warn("delete task after task deletion failed", "run", r.ID, "error", err)
		return cause
	}
	if err := o.store.DeleteActorActivity(tctx, r.ActorName); err != nil {
		o.logger.Warn("forget task after task deletion failed", "run", r.ID, "error", err)
	}
	o.deleteTaskTokenSecret(tctx, r.ActorName)
	return cause
}
