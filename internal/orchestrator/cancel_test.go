package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/fayusohenson/multica-substrate/internal/journal"
)

// cancelRun tears a run down without destroying its actor: the run is marked
// cancelled, the provider turn is aborted, the bridge waits briefly for the
// provider to settle, and the actor is suspended so partial work survives.
// Teardown failures are best-effort and joined into the returned error; the
// actor is still suspended (never deleted).
//
// A TEST DRIVER, not a production path: cancellation in production flows
// through the task-status poll (status.go -> finishRemoteRun), which owns the
// same teardown with the remote task's authority. The reconcile and metrics
// tests use this to drive a run into the cancelled state directly; it lives
// in a _test.go file so the shipped binary carries one cancellation path.
func (o *Orchestrator) cancelRun(ctx context.Context, runID string) error {
	r, err := o.Store.Run(ctx, runID)
	if err != nil {
		return fmt.Errorf("orchestrator: cancel run %q: %w", runID, err)
	}

	changed := false
	if err := o.Store.UpdateRun(ctx, runID, func(rr *journal.Run) error {
		switch rr.Status {
		case statusDone, statusFailed:
			// Cancellation must never clobber a finished run.
			return nil
		case statusCancelled:
			return nil
		}
		rr.Status = statusCancelled
		changed = true
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: mark run %q cancelled: %w", runID, err)
	}
	if !changed {
		// Already terminal, or cancelled by someone else: the metric and the
		// in-memory status belong to whoever made it terminal.
		return nil
	}
	o.incRunState("cancelled")
	r.Status = statusCancelled

	var errs []error
	sess, attachErr := o.attachProviderSession(ctx, &r)
	if attachErr != nil {
		errs = append(errs, attachErr)
	} else {
		if abortErr := sess.Abort(ctx); abortErr != nil {
			errs = append(errs, fmt.Errorf("orchestrator: abort run %q: %w", runID, abortErr))
		}
		wait := o.cancelWait
		if wait <= 0 {
			wait = defaultCancelWait
		}
		if waitErr := o.waitForTerminalFor(ctx, sess, r.EventCursor, wait); waitErr != nil {
			errs = append(errs, waitErr)
		}
		_ = sess.Close(ctx)
	}

	o.suspendAndTouch(ctx, &r)
	return errors.Join(errs...)
}
