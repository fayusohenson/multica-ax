package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Reconcile resumes the runs left non-terminal by a previous process. It is the
// startup path: runs are processed sequentially so a slow provider or Multica
// call cannot overlap another run's recovery.
//
// A restart has no task-scoped credential (it is never persisted), so surface
// work that requires one is never replayed. Each run's failure is recorded and
// joined; the remaining runs are still reconciled.
//
// Error semantics: the returned error joins every per-run recovery failure. It
// is non-fatal for the server — a single unrecoverable run must not stop the
// bridge from serving. The server logs the joined error and keeps running
// (claims, heartbeats and new runs are unaffected).
func (o *Orchestrator) Reconcile(ctx context.Context) error {
	runs, err := o.Store.RunsByStatus(ctx,
		statusClaimed, statusSubmitting, statusStreaming, statusFinalizing, statusCancelled)
	if err != nil {
		return fmt.Errorf("orchestrator: reconcile: list runs: %w", err)
	}

	var errs []error
	for i := range runs {
		r := runs[i]
		rctx, cancel := o.reconcileContext(ctx, &r)
		if err := o.reconcileRun(rctx, &r); err != nil {
			o.incReconcile("error")
			errs = append(errs, err)
		} else {
			o.incReconcile("ok")
		}
		cancel()
	}
	return errors.Join(errs...)
}

// reconcileContext bounds one run's recovery. An already-expired run still gets
// a short grace window so its terminal journal write can succeed, without
// letting a hung recovery block startup forever.
func (o *Orchestrator) reconcileContext(ctx context.Context, r *journal.Run) (context.Context, context.CancelFunc) {
	deadline := o.runDeadline(r)
	if !deadline.After(time.Now()) {
		return context.WithTimeout(ctx, reconcileExpiredGrace)
	}
	return context.WithDeadline(ctx, deadline)
}

// reconcileRun dispatches one leftover run to its status-specific resume.
//
// claimed and submitting are settled first: neither can be retried after a
// restart (R30), so they must never reach the crash-retry path. For the three
// remaining statuses the crash-recovery prerequisite runs first (only when the
// run owns an actor); handleCrash may finish the run by retrying its turn, so a
// done or failed status afterwards means there is nothing left to resume. A
// cancelled run is still swept: it needs its teardown even after a crash repair.
func (o *Orchestrator) reconcileRun(ctx context.Context, r *journal.Run) error {
	switch r.Status {
	case statusClaimed:
		return o.reconcileClaimed(ctx, r)
	case statusSubmitting:
		if err := o.reconcileSubmitting(ctx, r); err != nil && !isRemoteTermination(err) {
			return err
		}
		return nil
	}

	if r.ActorName != "" {
		if err := o.handleCrash(ctx, r); err != nil {
			if isRemoteTermination(err) {
				return nil
			}
			return err
		}
		if r.Status == statusDone || r.Status == statusFailed {
			return nil
		}
	}

	switch r.Status {
	case statusStreaming:
		if err := o.reconcileStreaming(ctx, r); err != nil && !isRemoteTermination(err) {
			return err
		}
		return nil
	case statusFinalizing:
		return o.reconcileFinalizing(ctx, r)
	case statusCancelled:
		return o.reconcileCancelled(ctx, r)
	default:
		return nil
	}
}

// reconcileClaimed fails a run that never started. The claim's task credential
// is gone, so the turn cannot be submitted safely; Multica is told to trigger
// it again (or to fail it when the deadline already passed).
func (o *Orchestrator) reconcileClaimed(ctx context.Context, r *journal.Run) error {
	if !r.Deadline.IsZero() && !r.Deadline.After(time.Now()) {
		return o.failReconciledRun(ctx, r,
			"deadline exceeded", "run deadline exceeded after a bridge restart", "deadline")
	}
	return o.failReconciledRun(ctx, r,
		"bridge restarted before the run started; trigger it again",
		"bridge restarted before the run started; trigger it again", "restarted")
}

// reconcileSubmitting resolves an ambiguous submission from the previous
// process. It never resends: the session history is searched for the exact
// prompt or provider message ID, polling only for the window that remains. A
// match continues streaming; an exhausted window fails the run instead of
// leaving it submitting forever.
func (o *Orchestrator) reconcileSubmitting(ctx context.Context, r *journal.Run) error {
	if r.PendingSubmit == nil {
		return o.failReconciledRun(ctx, r,
			"submission state missing after restart", "submission state missing after a bridge restart", "missing-submit")
	}

	window := o.submitWindow
	if window <= 0 {
		window = defaultSubmitWindow
	}
	if r.PendingSubmit.SentAt.IsZero() || time.Since(r.PendingSubmit.SentAt) > window {
		return o.failReconciledRun(ctx, r,
			"submission expired", "submission expired after a bridge restart", "submit-expired")
	}

	sess, err := o.attachProviderSession(ctx, r)
	if err != nil {
		return o.failReconciledRun(ctx, r,
			"provider session unavailable after restart", "provider session unavailable after a bridge restart", "attach")
	}
	defer func() { _ = sess.Close(ctx) }()

	remaining := window - time.Since(r.PendingSubmit.SentAt)
	var resumeErr error
	if remaining <= 0 {
		resumeErr = o.expireSubmit(ctx, r)
	} else {
		resumeErr = o.recoverSubmitWithin(ctx, r, sess,
			r.PendingSubmit.Text, r.PendingSubmit.ProviderMsgID, remaining)
	}
	if resumeErr != nil {
		if r.Status == statusFailed {
			// expireSubmit already posted the unconfirmed-submission
			// transcript; no claim loop is running, so reconciliation reports
			// the task with the PAT itself.
			_ = o.Multica.FailTask(ctx, runTask(r), "submission unconfirmed")
		}
		return resumeErr
	}

	// Submission confirmed and durably streaming; resume the stream tail.
	return o.streamAndFinalize(ctx, r, sess)
}

// reconcileStreaming re-attaches to the provider session and resumes the event
// stream from the durable cursor. The journal cursor is the "seen" mark, so
// already-reported events are not posted again.
func (o *Orchestrator) reconcileStreaming(ctx context.Context, r *journal.Run) error {
	sess, err := o.attachProviderSession(ctx, r)
	if err != nil {
		return o.failReconciledRun(ctx, r,
			"provider session unavailable after restart", "provider session unavailable after a bridge restart", "attach")
	}
	defer func() { _ = sess.Close(ctx) }()

	return o.streamAndFinalize(ctx, r, sess)
}

// streamAndFinalize runs the streaming tail of a resumed run. The file
// references the crashed process had already seen are unrecoverable, so a
// resumed turn usually has no artifacts; files observed after the resume point
// (or by a crash retry) are still delivered, degrading to notices because the
// upload needs the lost credential. The final text assembled before the crash is
// durable and seeds the turn, exactly as the terminal cursor does.
//
// The live event stream cannot replay events committed while the bridge was
// down, so the turn's fate is probed first: an idle agent loop means the turn
// settled while away (its terminal event never arrives) and the run finalizes
// from session history; a busy agent loop keeps streaming live. The turn is
// completed without the task-scoped credential (see finalizeRecovered): a
// restart never replays a credential-requiring surface write. Any failure
// here is terminal, so it is reported once and the run (and its actor) is
// torn down.
func (o *Orchestrator) streamAndFinalize(ctx context.Context, r *journal.Run, sess provider.Session) error {
	turn := &turnState{Cursor: r.EventCursor, FinalText: r.FinalText}

	ended, err := o.turnEndedWhileAway(ctx, sess)
	if err != nil {
		return o.failResumedRun(ctx, r, err)
	}
	if ended {
		return o.finalizeTurnEndedWhileAway(ctx, r, sess, turn)
	}
	// The turn is still running: seed the text it produced before the crash,
	// because the live stream only carries events from now on.
	if missed, err := o.missedTurnText(ctx, sess); err != nil {
		o.logger.Warn("history seed after restart failed", "run", r.ID, "error", err)
	} else if missed != "" {
		turn.FinalText = missed
	}

	if err := o.streamLoop(ctx, r, sess, turn); err != nil {
		if isRemoteTermination(err) {
			return err
		}
		return o.failResumedRun(ctx, r, err)
	}

	task, err := taskFromRun(r)
	if err != nil {
		return o.failResumedRun(ctx, r, err)
	}

	if err := o.finalizeRecovered(ctx, r, task, sess, turn); err != nil {
		return o.failResumedRun(ctx, r, err)
	}
	return nil
}

// WaitIdle: an idle return means the turn settled while away; budget expiry means it is still running.
func (o *Orchestrator) turnEndedWhileAway(ctx context.Context, sess provider.Session) (bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, o.recoveredTurnWait)
	defer cancel()
	err := sess.WaitIdle(waitCtx)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, context.DeadlineExceeded):
		return false, nil
	default:
		return false, err
	}
}

// missedTurnText reconstructs the running turn's assistant text from session
// history: everything after the last user message, joined like the event
// accumulation would. Events committed while the bridge was down are not
// replayable, so this is the only source for the text produced before the
// restart.
func (o *Orchestrator) missedTurnText(ctx context.Context, sess provider.Session) (string, error) {
	msgs, err := sess.History(ctx)
	if err != nil {
		return "", err
	}
	var parts []string
	for _, msg := range slices.Backward(msgs) {
		if msg.Role == "user" {
			break
		}
		if msg.Role == "assistant" && msg.Text != "" {
			parts = append(parts, msg.Text)
		}
	}
	slices.Reverse(parts)
	return strings.Join(parts, "\n"), nil
}

// finalizeTurnEndedWhileAway finalizes a run whose turn settled while the
// bridge was down. The recovered outcome is persisted first (persistRecoveredTurn),
// so a second crash re-enters the durably-finalizing path; then the run
// completes through the PAT-only recovered path. This is the RESTART path:
// there is no live task, so finalizeRecovered runs without the task-scoped
// credential.
func (o *Orchestrator) finalizeTurnEndedWhileAway(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) error {
	if err := o.persistRecoveredTurn(ctx, r, sess, turn); err != nil {
		return err
	}
	task, err := taskFromRun(r)
	if err != nil {
		return o.failResumedRun(ctx, r, err)
	}
	return o.finalizeRecovered(ctx, r, task, sess, turn)
}

// persistRecoveredTurn persists a turn that settled without the live stream
// delivering turn_end, WITHOUT completing the run: remote termination wins
// over local reconstruction; an idle session with no assistant output fails
// the run; otherwise the history-reconstructed text is durably committed as
// status finalizing with the guarded UpdateRun, and r.Status/turn.FinalText
// are set to match. Completion is the caller's job: the restart path
// (finalizeTurnEndedWhileAway) finalizes via finalizeRecovered, while the
// live path (streamLoop's idle probe) returns so HandleTask's normal finalize
// completes the run WITH the live task.
func (o *Orchestrator) persistRecoveredTurn(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) error {
	if err := o.checkTaskStatus(ctx, r, sess); err != nil {
		return err
	}
	missed, err := o.missedTurnText(ctx, sess)
	if err != nil {
		return o.failResumedRun(ctx, r, fmt.Errorf("session history after restart: %w", err))
	}
	if missed == "" {
		return o.failResumedRun(ctx, r,
			errors.New("the agent loop is idle and the turn produced no assistant output before the bridge restart"))
	}
	turn.FinalText = missed
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		if isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = statusFinalizing
		rr.FinalText = missed
		return nil
	}); err != nil {
		return o.failResumedRun(ctx, r, fmt.Errorf("persist recovered turn: %w", err))
	}
	r.Status = statusFinalizing
	return nil
}

// failResumedRun terminally fails a run whose resume failed. The failure is
// written once (transcript, FailTask, suspend); a failed failure-write is joined
// with the original cause so neither is hidden.
func (o *Orchestrator) failResumedRun(ctx context.Context, r *journal.Run, cause error) error {
	failErr := o.failReconciledRun(ctx, r,
		"run could not be resumed after a bridge restart",
		"run failed while resuming after a bridge restart", "resume-failed")
	if failErr != nil {
		return errors.Join(cause, failErr)
	}
	return cause
}

// finalizeRecovered finishes a resumed or crash-retried successful turn without
// the task-scoped credential, which a restart never persists (R30):
//
//   - chat: deliver the durable artifacts (uploads degrade to notices) with the
//     PAT-only completion;
//   - issue: never SetIssueStatus; complete, mark done, and post the restart
//     notice explaining that in_review was not reached;
//   - squad: never post a comment or record an evaluation (neither deduplicates
//     an ambiguous response); the run fails with a notice instead;
//   - anything else: no surface write.
//
// The turn's durable final text is forwarded to CompleteTask, so a resumed run
// reports the answer the provider already produced.
func (o *Orchestrator) finalizeRecovered(ctx context.Context, r *journal.Run, task multicaclient.Task, sess provider.Session, turn *turnState) error {
	output := turn.FinalText

	switch r.Kind {
	case journal.RunKindChat:
		// Chat artifacts are a best-effort surface; only cancellation is an
		// error.
		delivered, err := o.DeliverArtifacts(ctx, r, task, sess, turn.FinalText, turn.Files)
		if err != nil {
			return err
		}
		output = delivered
	case journal.RunKindIssue:
		// No SetIssueStatus: advancing the issue needs the lost credential.
		// The notice below explains the skipped transition.
	case journal.RunKindSquad:
		return o.failReconciledRun(ctx, r,
			"squad run could not be delivered after a bridge restart",
			"squad run failed after a bridge restart; no delegation comment or evaluation was posted",
			"restart-squad")
	}

	if err := o.Multica.CompleteTask(ctx, task, output); err != nil {
		return fmt.Errorf("orchestrator: complete recovered task %q: %w", r.TaskID, err)
	}
	if err := o.markReconciledDone(ctx, r); err != nil {
		return err
	}
	if r.Kind == journal.RunKindIssue {
		_ = o.postRunNotice(ctx, r, "text",
			"issue status was not advanced to in_review after a bridge restart",
			"restart-issue-notice")
	}
	return nil
}

// reconcileFinalizing finishes a run whose turn outcome was already committed.
// It never re-streams and never replays a non-idempotent surface write.
func (o *Orchestrator) reconcileFinalizing(ctx context.Context, r *journal.Run) error {
	switch r.Kind {
	case journal.RunKindChat:
		return o.finalizeReconciledChat(ctx, r)
	case journal.RunKindIssue:
		return o.finalizeReconciledIssue(ctx, r)
	case journal.RunKindSquad:
		return o.finalizeReconciledSquad(ctx, r)
	default:
		return o.markReconciledDone(ctx, r)
	}
}

// finalizeReconciledChat completes a chat task with the durable final text.
// Completion uses the Multica user token, so no task credential is needed.
// A completion Multica definitively refused means the task is already
// terminal server-side (the completion can be a replay: the previous process
// completed the task but died before the done-mark committed), so the run is
// finished, never reported as a failure.
func (o *Orchestrator) finalizeReconciledChat(ctx context.Context, r *journal.Run) error {
	task, err := taskFromRun(r)
	if err != nil {
		return o.failReconciledRun(ctx, r,
			"chat completion failed after a bridge restart",
			"chat run failed after a bridge restart", "restart-chat")
	}
	if err := o.Multica.CompleteTask(ctx, task, r.FinalText); err != nil {
		if definitivelyRefused(err) {
			o.logger.Warn("reconciled completion refused server-side; treating the task as already ended",
				"run", r.ID, "task", r.TaskID, "error", err)
			return o.markReconciledDone(ctx, r)
		}
		return o.failReconciledRun(ctx, r,
			"chat completion failed after a bridge restart",
			"chat run failed after a bridge restart", "restart-chat")
	}
	return o.markReconciledDone(ctx, r)
}

// finalizeReconciledIssue marks the run done without advancing the issue. A
// restart has no task credential, so no in_review transition is possible; the
// notice tells the user why the issue status did not move. Completion itself is
// PAT-only, so it always runs. A completion Multica definitively refused means
// the previous process's completion already landed (the crash fell between
// CompleteTask and the done-mark): the issue was advanced then, so the
// restart notice is skipped and the run is finished, never failed.
func (o *Orchestrator) finalizeReconciledIssue(ctx context.Context, r *journal.Run) error {
	task, err := taskFromRun(r)
	if err != nil {
		return o.failReconciledRun(ctx, r,
			"issue completion failed after a bridge restart",
			"issue run failed after a bridge restart", "restart-issue")
	}
	if err := o.Multica.CompleteTask(ctx, task, r.FinalText); err != nil {
		if definitivelyRefused(err) {
			o.logger.Warn("reconciled completion refused server-side; treating the task as already ended",
				"run", r.ID, "task", r.TaskID, "error", err)
			return o.markReconciledDone(ctx, r)
		}
		return o.failReconciledRun(ctx, r,
			"issue completion failed after a bridge restart",
			"issue run failed after a bridge restart", "restart-issue")
	}
	if err := o.markReconciledDone(ctx, r); err != nil {
		return err
	}
	_ = o.postRunNotice(ctx, r, "text",
		"issue status was not advanced to in_review after a bridge restart",
		"restart-issue-notice")
	return nil
}

// finalizeReconciledSquad fails the run and never posts a delegation comment or
// records an evaluation: neither endpoint deduplicates an ambiguous response.
func (o *Orchestrator) finalizeReconciledSquad(ctx context.Context, r *journal.Run) error {
	return o.failReconciledRun(ctx, r,
		"squad run could not be delivered after a bridge restart",
		"squad run failed after a bridge restart; no delegation comment or evaluation was posted",
		"restart-squad")
}

// reconcileCancelled completes the teardown a cancelled run may have missed:
// abort best-effort, wait briefly for the provider to settle, then suspend. The
// wait is capped well below cancelRun's: startup must not block for a minute on
// a turn that is already cancelled.
func (o *Orchestrator) reconcileCancelled(ctx context.Context, r *journal.Run) error {
	sess, err := o.attachProviderSession(ctx, r)
	if err == nil {
		_ = sess.Abort(ctx)
		_ = o.waitForTerminalFor(ctx, sess, r.EventCursor, o.cancelSweepWait())
		_ = sess.Close(ctx)
	}
	o.suspendAndTouch(ctx, r)
	return nil
}

// cancelSweepWait is the cancellation settle window used by a startup sweep.
func (o *Orchestrator) cancelSweepWait() time.Duration {
	wait := o.cancelWait
	if wait <= 0 {
		wait = defaultCancelWait
	}
	return min(wait, reconcileCancelWait)
}

// markReconciledDone moves a run to done and suspends its actor. Every
// recovered completion (finalizing reconciliation and finalizeRecovered) goes
// through here, so this is the single place the done counter is incremented and
// it happens only after the durable transition succeeds.
func (o *Orchestrator) markReconciledDone(ctx context.Context, r *journal.Run) error {
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.Status = statusDone
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: mark reconciled run %q done: %w", r.ID, err)
	}
	o.incRunState("done")
	r.Status = statusDone
	o.suspendAndTouch(ctx, r)
	return nil
}

// failReconciledRun terminally fails a run that a restart cannot resume, posts
// one error transcript, reports the failure with the PAT, and suspends the
// actor best-effort.
func (o *Orchestrator) failReconciledRun(ctx context.Context, r *journal.Run, reason, notice, keySuffix string) error {
	transitioned, err := o.failTerminalRun(ctx, r, failSpec{
		guarded:      true,
		clearPending: true,
		notice:       notice,
		noticeKey:    keySuffix,
		failReason:   reason,
		suspend:      suspendTouch,
	})
	if err != nil {
		return fmt.Errorf("orchestrator: fail reconciled run %q: %w", r.ID, err)
	}
	if !transitioned {
		// Nothing was written: the run already reached a terminal status and
		// must not be reported a second time.
		return nil
	}
	r.Status = statusFailed
	r.PendingSubmit = nil
	return fmt.Errorf("orchestrator: reconciled run %q: %s", r.ID, reason)
}

// suspendAndTouch releases an actor after recovery. It is always best-effort:
// the run's durable state is authoritative.
func (o *Orchestrator) suspendAndTouch(ctx context.Context, r *journal.Run) {
	if r.ActorName == "" {
		return
	}
	err := o.Substrate.SuspendActor(ctx, r.ActorName, false)
	if errors.Is(err, substrate.ErrNotFound) {
		// The actor was deleted (e.g. its task was deleted): drop any stale
		// activity row instead of recreating it through TouchActor.
		_ = o.Store.DeleteActorActivity(ctx, r.ActorName)
		return
	}
	_ = o.Store.TouchActor(ctx, r.ActorName, time.Now().UTC())
}

// postRunNotice posts one bridge-authored transcript message for a run.
func (o *Orchestrator) postRunNotice(ctx context.Context, r *journal.Run, msgType, content, keySuffix string) error {
	var task multicaclient.Task
	if parsed, err := taskFromRun(r); err == nil {
		task = parsed
	} else {
		task = runTask(r)
	}
	return o.Multica.PostTranscript(ctx, task, multicaclient.TranscriptMessage{
		Type:           msgType,
		Content:        content,
		IdempotencyKey: r.TaskID + ":" + keySuffix,
	})
}

// runTask rebuilds the minimal task identity needed by PAT-based calls.
func runTask(r *journal.Run) multicaclient.Task {
	return multicaclient.Task{
		RunID:       r.ID,
		TaskID:      r.TaskID,
		WorkspaceID: r.WorkspaceID,
		AgentID:     r.AgentID,
		Kind:        string(r.Kind),
	}
}

// taskFromRun reconstructs the sanitized task from the journal payload. The
// task credential was stripped before persistence, which is exactly what the
// restart path expects.
func taskFromRun(r *journal.Run) (multicaclient.Task, error) {
	var task multicaclient.Task
	if len(r.Payload) == 0 {
		return task, fmt.Errorf("orchestrator: run %q has no task payload", r.ID)
	}
	if err := json.Unmarshal(r.Payload, &task); err != nil {
		return task, fmt.Errorf("orchestrator: decode task payload for run %q: %w", r.ID, err)
	}
	if task.RunID == "" {
		task.RunID = r.ID
	}
	if task.TaskID == "" {
		task.TaskID = r.TaskID
	}
	if task.Kind == "" {
		task.Kind = string(r.Kind)
	}
	if task.WorkspaceID == "" {
		task.WorkspaceID = r.WorkspaceID
	}
	if task.AgentID == "" {
		task.AgentID = r.AgentID
	}
	return task, nil
}

// retrySessionWithBackoff retries one provider session operation with doubling
// backoff: design §4.3 promises that transient router errors (503 while
// parked) and a fresh actor's server still booting retry within the run
// deadline instead of terminally failing a recoverable run. When stop is set,
// a matching error is returned immediately so the caller can fall back (a
// session that is definitively gone cannot be retried into existence).
func (o *Orchestrator) retrySessionWithBackoff(ctx context.Context, op func() (provider.Session, error), stop func(error) bool) (provider.Session, error) {
	attempts := max(o.attachAttempts, 1)
	backoff := o.attachBackoff
	var lastErr error
	for i := range attempts {
		if i > 0 {
			if !sleepCtx(ctx, backoff) {
				return nil, ctx.Err()
			}
			backoff *= 2
		}
		sess, err := op()
		if err == nil {
			return sess, nil
		}
		lastErr = err
		if stop != nil && stop(err) {
			break
		}
	}
	return nil, lastErr
}

// attachWithRetry retries a session (re)attach with backoff (see
// retrySessionWithBackoff). A session that is definitively gone
// (provider.ErrSessionGone) is returned immediately so the caller can fall
// back to a fresh session.
func (o *Orchestrator) attachWithRetry(ctx context.Context, prov provider.Provider, sessionID string, opts provider.SessionOpts) (provider.Session, error) {
	sess, err := o.retrySessionWithBackoff(ctx, func() (provider.Session, error) {
		return prov.Attach(ctx, sessionID, opts)
	}, func(err error) bool { return errors.Is(err, provider.ErrSessionGone) })
	if err != nil {
		return nil, fmt.Errorf("orchestrator: attach provider session %q: %w", sessionID, err)
	}
	return sess, nil
}

// startWithRetry retries a fresh session start with backoff (see
// retrySessionWithBackoff).
func (o *Orchestrator) startWithRetry(ctx context.Context, prov provider.Provider, opts provider.SessionOpts) (provider.Session, error) {
	sess, err := o.retrySessionWithBackoff(ctx, func() (provider.Session, error) {
		return prov.Start(ctx, opts)
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: start provider session: %w", err)
	}
	return sess, nil
}

// attachProviderSession re-attaches to the run's durable provider session. It never creates a session.
func (o *Orchestrator) attachProviderSession(ctx context.Context, r *journal.Run) (provider.Session, error) {
	if strings.TrimSpace(r.ProviderSessionID) == "" {
		return nil, fmt.Errorf("orchestrator: run %q has no provider session id to attach", r.ID)
	}
	profileName, profile, _, _, err := o.resolveProfile(r.AgentID)
	if err != nil {
		return nil, err
	}
	provName := r.Profile
	if provName == "" {
		provName = profileName
	}
	prov, err := o.ProviderFor(provName, r.ActorName)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: provider for profile %q: %w", provName, err)
	}
	sess, err := o.attachWithRetry(ctx, prov, r.ProviderSessionID, o.sessionOpts(profile))
	if err != nil {
		return nil, fmt.Errorf("orchestrator: attach provider session for run %q: %w", r.ID, err)
	}
	return sess, nil
}

func isTerminalStatus(status journal.RunStatus) bool {
	switch status {
	case statusDone, statusFailed, statusCancelled:
		return true
	}
	return false
}
