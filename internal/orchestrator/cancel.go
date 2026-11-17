package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// cancelRun tears a run down without destroying its actor: the run is marked
// cancelled, the provider turn is aborted, the bridge waits briefly for the
// provider to settle, and the actor is suspended so partial work survives.
// Teardown failures are best-effort and joined into the returned error; the
// actor is still suspended (never deleted).
//
// Not wired into production (cancellation flows through the status poll in
// status.go); retained for tests and programmatic use, so not dead code.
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

// waitForTerminalFor waits at most wait for the provider stream to report a
// terminal event. It also accepts a closed stream: V2 has no separate idle
// event, so a closed stream means the aborted turn will not report again.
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

// handleCrash repairs a CRASHED actor and retries the run's turn at most once.
// The retry budget is durable: a second crash across restarts fails the run
// instead of looping. The method has no effect when the actor is not crashed.
func (o *Orchestrator) handleCrash(ctx context.Context, r *journal.Run) error {
	if r.ActorName == "" {
		return nil
	}
	st, err := o.Substrate.ActorState(ctx, r.ActorName)
	if err != nil {
		return fmt.Errorf("orchestrator: actor %q state for crash recovery: %w", r.ActorName, err)
	}
	if st.State != actorCrashed {
		return nil
	}

	if err := o.Substrate.RevertActor(ctx, r.ActorName); err != nil {
		return fmt.Errorf("orchestrator: revert crashed actor %q: %w", r.ActorName, err)
	}
	// Same resume retry as ensureActor's crashed-actor path: a temporarily
	// full worker pool (ResourceExhausted) must not fail crash recovery on
	// the first blip.
	if err := o.resumeWithRetry(ctx, r.ActorName); err != nil {
		return fmt.Errorf("orchestrator: resume reverted actor %q: %w", r.ActorName, err)
	}

	// The turn outcome (or cancellation) is already durable; replaying the
	// provider turn would duplicate work. Reconcile finishes or suspends below.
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
			"actor crashed again after a crash retry",
			"run failed after the actor crashed again")
	}

	task, err := taskFromRun(r)
	if err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}

	sess, err := o.attachProviderSession(ctx, r)
	if err != nil {
		sess, err = o.startRetrySession(ctx, r, task)
		if err != nil {
			// A bootstrap turn interrupted by a remote termination has already
			// been torn down (abort + suspend/delete + cancel-ack) by
			// handleInterruptedTurn; failing the run here would double-report
			// and re-suspend it.
			if isRemoteTermination(err) {
				return err
			}
			return o.failCrashedRun(ctx, r,
				"provider session unavailable after crash",
				"run failed after the actor crashed because its provider session was lost")
		}
	}
	defer func() { _ = sess.Close(ctx) }()

	// Bound the retry stream to the session's current end so the crashed
	// turn's earlier events are not replayed into the retry's transcripts.
	latest, err := sess.LatestEventID(ctx)
	if err != nil {
		return o.failCrashedRun(ctx, r,
			"provider event baseline unavailable after crash",
			"run failed after the actor crashed because its event baseline was lost")
	}
	if baseline := maxCursor(r.EventCursor, latest); baseline != r.EventCursor {
		if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
			rr.EventCursor = baseline
			return nil
		}); err != nil {
			return o.failCrashRecovery(ctx, r,
				fmt.Errorf("orchestrator: persist crash-retry baseline for run %q: %w", r.ID, err))
		}
		r.EventCursor = baseline
	}

	prompt := o.taskTurnPrompt(o.liveProfile(r.Profile), task)
	if r.PendingSubmit != nil && strings.TrimSpace(r.PendingSubmit.Text) != "" {
		prompt = r.PendingSubmit.Text
	}

	if err := o.submitTurn(ctx, r, sess, prompt); err != nil {
		return o.failCrashRecovery(ctx, r, err)
	}

	// The retried turn is submitted fresh, so FinalText starts empty: only the
	// journal cursor bounds what the retry reports.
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

// failCrashRecovery terminally fails a run whose crash retry failed. The
// failure is reported once (transcript, FailTask, suspend) via failReconciledRun;
// a failed failure-write is joined with the original cause.
func (o *Orchestrator) failCrashRecovery(ctx context.Context, r *journal.Run, cause error) error {
	failErr := o.failReconciledRun(ctx, r,
		"run could not be recovered after a crash",
		"run failed while recovering from a crash", "crash-recovery")
	if failErr != nil {
		return errors.Join(cause, failErr)
	}
	return cause
}

// startRetrySession starts a fresh provider session for a crash retry, applying
// the bootstrap rule: a repository workspace that was never bootstrapped
// is cloned before the retried turn is submitted.
func (o *Orchestrator) startRetrySession(ctx context.Context, r *journal.Run, task multicaclient.Task) (provider.Session, error) {
	profileName, profile, _, _, err := o.resolveProfile(task.AgentID)
	if err != nil {
		return nil, err
	}
	prov, err := o.ProviderFor(profileName, r.ActorName)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: provider for profile %q: %w", profileName, err)
	}
	// startWithRetry applies the §4.3 transport retry: a transient router
	// error must not terminally fail a recoverable run mid-crash-repair. The
	// turn-retry budget (at most one) is enforced separately above.
	sess, err := o.startWithRetry(ctx, prov, o.sessionOpts(profile))
	if err != nil {
		return nil, err
	}

	sessionID := sess.SessionID()
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.ProviderSessionID = sessionID
		// A new provider session restarts durable event numbering, so a
		// cursor from the crashed session would make every event of the
		// retried turn look like replay (the run would hang to its deadline).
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

	baseline, err := sess.LatestEventID(ctx)
	if err != nil {
		_ = sess.Close(ctx)
		return nil, fmt.Errorf("orchestrator: crash-retry bootstrap baseline for run %q: %w", r.ID, err)
	}
	if err := o.bootstrap(ctx, sess, task); err != nil {
		_ = sess.Close(ctx)
		return nil, err
	}
	terminal, err := o.drainBootstrapTurn(ctx, r, sess, baseline)
	if err != nil {
		_ = sess.Close(ctx)
		return nil, err
	}
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.BootstrapDone = true
		if terminal != "" {
			rr.EventCursor = terminal
		}
		return nil
	}); err != nil {
		_ = sess.Close(ctx)
		return nil, fmt.Errorf("orchestrator: mark crash-retry bootstrap done for run %q: %w", r.ID, err)
	}
	r.BootstrapDone = true
	if terminal != "" {
		r.EventCursor = terminal
	}
	return sess, nil
}

func (o *Orchestrator) bumpCrashRetries(ctx context.Context, runID string) (int, error) {
	var retries int
	if err := o.Store.UpdateRun(ctx, runID, func(rr *journal.Run) error {
		rr.CrashRetries++
		retries = rr.CrashRetries
		return nil
	}); err != nil {
		return 0, fmt.Errorf("orchestrator: record crash retry for run %q: %w", runID, err)
	}
	return retries, nil
}

// failCrashedRun terminally fails a run whose crash could not be recovered,
// with one error transcript, a PAT-based FailTask and a best-effort actor
// suspend. A run that is already terminal is left untouched and not reported
// again.
func (o *Orchestrator) failCrashedRun(ctx context.Context, r *journal.Run, reason, notice string) error {
	transitioned, err := o.failTerminalRun(ctx, r, failSpec{
		guarded:      true,
		clearPending: true,
		notice:       notice,
		noticeKey:    "crash-failed",
		failReason:   reason,
		suspend:      suspendTouch,
	})
	if err != nil {
		return fmt.Errorf("orchestrator: fail crashed run %q: %w", r.ID, err)
	}
	if !transitioned {
		return nil
	}
	r.Status = statusFailed
	r.PendingSubmit = nil
	return fmt.Errorf("orchestrator: crashed run %q: %s", r.ID, reason)
}
