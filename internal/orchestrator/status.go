package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// defaultStatusPollInterval is how often a streaming run asks Multica whether
// the task was cancelled, deleted, or ended server-side.
const defaultStatusPollInterval = 2 * time.Second

// statusPollTimeout bounds one status request so a hung Multica server cannot
// stall the provider event loop (the run deadline still bounds the run).
const statusPollTimeout = 10 * time.Second

// remoteTeardownTimeout bounds the teardown of a remotely terminated run. It is
// detached from the run context so a cancelled/deleted task still gets its
// abort, journal transition and actor cleanup.
const remoteTeardownTimeout = 30 * time.Second

// Remote task termination sentinels. Every caller must distinguish "Multica
// already ended this task" from a provider or bridge failure: the remote task is
// terminal, so it must never be reported again with FailTask.
var (
	errRunCancelled = errors.New("orchestrator: run cancelled by Multica")
	errRunStopped   = errors.New("orchestrator: run ended by Multica")
	errTaskDeleted  = errors.New("orchestrator: task deleted on Multica")
)

// isRemoteTermination reports whether err means Multica already ended the task.
func isRemoteTermination(err error) bool {
	return errors.Is(err, errRunCancelled) ||
		errors.Is(err, errRunStopped) ||
		errors.Is(err, errTaskDeleted)
}

func (o *Orchestrator) statusPollInterval() time.Duration {
	if o.taskStatusInterval > 0 {
		return o.taskStatusInterval
	}
	return defaultStatusPollInterval
}

func (o *Orchestrator) taskStatus(ctx context.Context, taskID string) (string, error) {
	pctx, cancel := context.WithTimeout(ctx, statusPollTimeout)
	defer cancel()
	return o.Multica.TaskStatus(pctx, taskID)
}

// checkTaskStatus polls Multica once and tears the run down when the task is no
// longer ours to run. It returns nil while the task is still running, and one of
// the termination sentinels after applying the teardown.
//
// A status poll failure is transient: the run deadline still bounds execution,
// so the stream keeps going and the next tick retries. A 404 is different — the
// task was deleted, which is the daemon's hard-interruption signal.
func (o *Orchestrator) checkTaskStatus(ctx context.Context, r *journal.Run, sess provider.Session) error {
	status, err := o.taskStatus(ctx, r.TaskID)
	switch {
	case err != nil && multicaclient.IsNotFound(err):
		return o.terminateRemoteRun(ctx, r, sess, errTaskDeleted)
	case err != nil:
		o.logger.Debug("task status poll failed", "run", r.ID, "error", err)
		return nil
	}

	switch status {
	case "cancelled":
		return o.terminateRemoteRun(ctx, r, sess, errRunCancelled)
	case "failed", "completed":
		return o.terminateRemoteRun(ctx, r, sess, errRunStopped)
	default:
		// dispatched/running (or a newer status we do not act on): keep going.
		return nil
	}
}

func (o *Orchestrator) terminateRemoteRun(ctx context.Context, r *journal.Run, sess provider.Session, cause error) error {
	return o.finishRemoteRun(ctx, r, sess, cause,
		errors.Is(cause, errRunCancelled), errors.Is(cause, errTaskDeleted))
}

// handleInterruptedTurn classifies a provider interruption
// (session.execution.interrupted: user, shutdown, superseded, inactivity) and
// tears the run down. An interruption is a cancellation, not a run failure, so
// the run never reaches failed here. The daemon is acknowledged only when it
// already reports the task as cancelled; a provider-side interruption that the
// server has not observed leaves the task to its own timeout.
func (o *Orchestrator) handleInterruptedTurn(ctx context.Context, r *journal.Run, sess provider.Session) error {
	status, err := o.taskStatus(ctx, r.TaskID)
	switch {
	case err != nil && multicaclient.IsNotFound(err):
		return o.terminateRemoteRun(ctx, r, sess, errTaskDeleted)
	case err == nil && status == "cancelled":
		return o.terminateRemoteRun(ctx, r, sess, errRunCancelled)
	case err == nil && (status == "failed" || status == "completed"):
		return o.finishRemoteRun(ctx, r, sess, errRunStopped, false, false)
	default:
		return o.finishRemoteRun(ctx, r, sess, errRunCancelled, false, false)
	}
}

// finishRemoteRun applies a terminal state to a streaming run:
//
//   - abort the provider turn so no sandbox work outlives the task;
//   - persist the local terminal status (cancelled for cancellation/deletion,
//     failed for a server-side failed/completed);
//   - acknowledge a cancellation with the daemon PAT when ack is set;
//   - suspend the actor, or delete it immediately when the task was deleted
//     (spec §4.5: a deleted task has no owner for partial work).
//
// Every step after the journal transition is best-effort: the run is already
// terminal remotely and locally, so a teardown error must not resurrect it.
func (o *Orchestrator) finishRemoteRun(ctx context.Context, r *journal.Run, sess provider.Session, cause error, ack, deleted bool) error {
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
	if err := o.Store.UpdateRun(tctx, r.ID, func(rr *journal.Run) error {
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
		// A concurrent cancel/finalize already made the run terminal and owns
		// the teardown; do not repeat the acknowledgement or actor cleanup.
		return cause
	}
	o.incRunState(string(next))
	r.Status = next
	r.PendingSubmit = nil

	if ack {
		if err := o.Multica.CancelAck(tctx, runTask(r)); err != nil {
			o.logger.Warn("cancel acknowledgement failed", "run", r.ID, "error", err)
		}
	}

	if deleted {
		if r.ActorName != "" {
			if err := o.Substrate.DeleteActor(tctx, r.ActorName); err != nil && !errors.Is(err, substrate.ErrNotFound) {
				// Keep the activity row: the actor still exists (or may be
				// retried), so the TTL reaper must still be able to find it.
				o.logger.Warn("delete actor after task deletion failed", "run", r.ID, "error", err)
			} else {
				if err := o.Store.DeleteActorActivity(tctx, r.ActorName); err != nil {
					o.logger.Warn("forget actor after task deletion failed", "run", r.ID, "error", err)
				}
				// The actor is gone; its per-actor token Secret is dead weight.
				o.deleteTaskTokenSecret(tctx, r.ActorName)
			}
		}
	} else {
		o.suspendAndTouch(tctx, r)
	}
	return cause
}
