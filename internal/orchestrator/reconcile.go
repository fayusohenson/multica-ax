package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// Reconcile resumes the runs a previous process left non-terminal, one at a
// time. A restart has no task-scoped credential (it is never persisted), so
// surface writes that need one are never replayed. The returned error joins
// every per-run failure; it is not fatal for the server.
func (o *Orchestrator) Reconcile(ctx context.Context) error {
	reconcile, err := o.BeginReconcile(ctx)
	if err != nil {
		return err
	}
	return reconcile()
}

// BeginReconcile lists the leftover runs and takes their task locks, so a new
// claim for one of those tasks waits for its recovery while other claims
// proceed. The returned func is Reconcile's work; it releases each task's lock
// after the task's last leftover run and must be called exactly once.
func (o *Orchestrator) BeginReconcile(ctx context.Context) (func() error, error) {
	runs, err := o.store.RunsByStatus(ctx,
		statusClaimed, statusSubmitting, statusStreaming, statusFinalizing, statusCancelled)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: reconcile: list runs: %w", err)
	}
	unlocks := map[string]func(){}
	lastRun := map[string]int{}
	for i, r := range runs {
		if r.ActorName == "" {
			continue
		}
		lastRun[r.ActorName] = i
		if unlocks[r.ActorName] != nil {
			continue
		}
		unlock, err := o.taskLocks.lock(ctx, r.ActorName)
		if err != nil {
			for _, unlock := range unlocks {
				unlock()
			}
			return nil, fmt.Errorf("orchestrator: reconcile: lock task %q: %w", r.ActorName, err)
		}
		unlocks[r.ActorName] = unlock
	}
	return func() error { return o.reconcileRuns(ctx, runs, unlocks, lastRun) }, nil
}

func (o *Orchestrator) reconcileRuns(ctx context.Context, runs []journal.Run, unlocks map[string]func(), lastRun map[string]int) error {
	var errs []error
	for i, r := range runs {
		rctx, cancel := o.reconcileContext(ctx, &r)
		if err := o.reconcileRun(rctx, &r); err != nil {
			o.metrics.IncReconcile("error")
			errs = append(errs, err)
		} else {
			o.metrics.IncReconcile("ok")
		}
		cancel()
		// Reconciliation finishes the run in this pass, so the task token the
		// previous process left in the per-task Secret must not outlive it.
		if r.ActorName != "" {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
			if err := o.clearTaskToken(cctx, r.ActorName); err != nil {
				o.logger.Warn("clear task token after reconcile failed", "run", r.ID, "error", err)
			}
			cancel()
			if lastRun[r.ActorName] == i {
				unlocks[r.ActorName]()
			}
		}
	}
	return errors.Join(errs...)
}

// reconcileContext bounds one run's recovery by its deadline. An expired run
// still gets a short grace window for its terminal journal write.
func (o *Orchestrator) reconcileContext(ctx context.Context, r *journal.Run) (context.Context, context.CancelFunc) {
	deadline := o.runDeadline(r)
	if !deadline.After(time.Now()) {
		return context.WithTimeout(ctx, reconcileExpiredGrace)
	}
	return context.WithDeadline(ctx, deadline)
}

// ignoreRemoteTermination drops an error that only says Multica already ended
// the task: its teardown has been applied and there is nothing to report.
func ignoreRemoteTermination(err error) error {
	if isRemoteTermination(err) {
		return nil
	}
	return err
}

// reconcileRun dispatches one leftover run. claimed and submitting runs can
// never be retried after a restart, so they are settled before the crash
// repair; for the other statuses a crash repair may itself finish the run.
// A submitting or streaming run whose task Multica already ended is torn down
// first, never reattached.
func (o *Orchestrator) reconcileRun(ctx context.Context, r *journal.Run) error {
	switch r.Status {
	case statusClaimed:
		return o.reconcileClaimed(ctx, r)
	case statusSubmitting, statusStreaming:
		if err := o.checkTaskStatus(ctx, r, nil); err != nil {
			return ignoreRemoteTermination(err)
		}
	}
	if r.Status == statusSubmitting {
		return ignoreRemoteTermination(o.reconcileSubmitting(ctx, r))
	}

	if r.ActorName != "" {
		if err := o.handleCrash(ctx, r); err != nil {
			return ignoreRemoteTermination(err)
		}
		if r.Status == statusDone || r.Status == statusFailed {
			return nil
		}
	}

	switch r.Status {
	case statusStreaming:
		return ignoreRemoteTermination(o.reconcileStreaming(ctx, r))
	case statusFinalizing:
		return o.reconcileFinalizing(ctx, r)
	case statusCancelled:
		return o.reconcileCancelled(ctx, r)
	}
	return nil
}

// reconcileClaimed fails a run that never started: without the task
// credential its turn cannot be submitted, so Multica must trigger it again.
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
// process without ever resending it: session history is searched for the
// remainder of the submission window, then the run streams or fails.
func (o *Orchestrator) reconcileSubmitting(ctx context.Context, r *journal.Run) error {
	if r.PendingSubmit == nil {
		return o.failReconciledRun(ctx, r,
			"submission state missing after restart", "submission state missing after a bridge restart", "missing-submit")
	}
	if r.PendingSubmit.SentAt.IsZero() || time.Since(r.PendingSubmit.SentAt) > o.submitWindow {
		return o.failReconciledRun(ctx, r,
			"submission expired", "submission expired after a bridge restart", "submit-expired")
	}

	sess, err := o.attachProviderSession(ctx, r)
	if err != nil {
		return o.failReconciledRun(ctx, r,
			"provider session unavailable after restart", "provider session unavailable after a bridge restart", "attach")
	}
	defer func() { _ = sess.Close(ctx) }()

	expire := o.expireSubmit
	if r.TurnCompleted {
		expire = expireUnconfirmed
	}
	var resumeErr error
	if remaining := o.submitWindow - time.Since(r.PendingSubmit.SentAt); remaining <= 0 {
		resumeErr = expire(ctx, r)
	} else {
		resumeErr = o.recoverSubmit(ctx, r, sess, *r.PendingSubmit, r.PendingSubmit.ProviderMsgID, remaining, expire)
	}
	if resumeErr != nil {
		if errors.Is(resumeErr, errSubmitUnconfirmed) {
			_, err := o.keepCompletedTurnAfterRestart(ctx, r)
			return err
		}
		if r.Status == statusFailed {
			// No claim loop reports this run; expireSubmit posted the notice.
			_ = o.multica.FailTask(ctx, runTask(r), "submission unconfirmed")
		}
		return resumeErr
	}
	return o.streamAndFinalize(ctx, r, sess)
}

// reconcileStreaming re-attaches to the provider session and resumes the
// stream from the durable cursor, so reported events are not posted again.
func (o *Orchestrator) reconcileStreaming(ctx context.Context, r *journal.Run) error {
	sess, err := o.attachProviderSession(ctx, r)
	if err != nil {
		return o.failReconciledRun(ctx, r,
			"provider session unavailable after restart", "provider session unavailable after a bridge restart", "attach")
	}
	defer func() { _ = sess.Close(ctx) }()
	return o.streamAndFinalize(ctx, r, sess)
}

// streamAndFinalize runs the streaming tail of a resumed run. The turn is
// probed first: an idle agent loop means it settled while away (possibly
// without a terminal event, if the agent server was restarted) and is
// finalized from session history; otherwise it is streamed live from the
// durable cursor. Any failure is terminal for the run.
func (o *Orchestrator) streamAndFinalize(ctx context.Context, r *journal.Run, sess provider.Session) error {
	turn := &turnState{Cursor: r.EventCursor, FinalText: r.FinalText}

	ended, err := o.turnEndedWhileAway(ctx, sess)
	if err != nil {
		return o.failResumedRun(ctx, r, err)
	}
	if ended {
		return o.finalizeTurnEndedWhileAway(ctx, r, sess, turn)
	}

	if err := o.streamLoop(ctx, r, sess, turn); err != nil {
		if isRemoteTermination(err) {
			return err
		}
		return o.failResumedRun(ctx, r, err)
	}
	// The stream resumed after the durable cursor, so text posted before the
	// restart is missing from turn.FinalText; history has the final answer.
	if missed, err := o.missedTurnText(ctx, sess); err != nil {
		o.logger.Warn("history read after a resumed turn failed; completing with the streamed text", "run", r.ID, "error", err)
	} else if missed != "" {
		turn.FinalText = missed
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

// finalizeTurnEndedWhileAway persists and completes a turn that settled while
// the bridge was down. The persisted finalizing state makes a second crash
// re-enter through reconcileFinalizing.
func (o *Orchestrator) finalizeTurnEndedWhileAway(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) error {
	if err := o.persistRecoveredTurn(ctx, r, sess, turn); err != nil {
		if isRemoteTermination(err) {
			return err
		}
		return o.failResumedRun(ctx, r, err)
	}
	task, err := taskFromRun(r)
	if err != nil {
		return o.failResumedRun(ctx, r, err)
	}
	return o.finalizeRecovered(ctx, r, task, sess, turn)
}

// turnEndedWhileAway probes the agent loop: an idle return means the turn
// settled while the bridge was down; probe expiry means it is still running.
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

// missedTurnText reads the current turn's final answer from session history:
// the last assistant message after the last user message.
func (o *Orchestrator) missedTurnText(ctx context.Context, sess provider.Session) (string, error) {
	msgs, err := sess.History(ctx)
	if err != nil {
		return "", err
	}
	for _, msg := range slices.Backward(msgs) {
		if msg.Role == "user" {
			break
		}
		if msg.Role == "assistant" && msg.Text != "" {
			return msg.Text, nil
		}
	}
	return "", nil
}

// persistRecoveredTurn durably commits a turn that settled without the stream
// delivering turn_end, as status finalizing with the text and usage of the
// terminal event the agent server logged, else the text from history. A
// remote termination wins over the reconstruction, and a logged error event
// or an idle session with no assistant output is an error. Failing or
// completing the run is the caller's job.
func (o *Orchestrator) persistRecoveredTurn(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) error {
	if err := o.checkTaskStatus(ctx, r, sess); err != nil {
		return err
	}
	terminal, hasTerminal := o.unseenTerminalEvent(ctx, r, sess)
	if hasTerminal && terminal.Kind == provider.EventError {
		return o.recoveredTurnError(ctx, r, sess, turn, terminal)
	}
	text := ""
	if hasTerminal && terminal.Kind == provider.EventTurnEnd {
		text = terminal.Text
	}
	if text == "" {
		missed, err := o.missedTurnText(ctx, sess)
		if err != nil {
			return fmt.Errorf("session history after restart: %w", err)
		}
		text = missed
	}
	if text == "" {
		return errors.New("the agent loop is idle and the turn produced no assistant output before the bridge restart")
	}
	turn.FinalText = text
	var usage []provider.Usage
	cursor := r.EventCursor
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		if isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = statusFinalizing
		rr.FinalText = text
		rr.TurnCompleted = true
		// The cursor moves onto the terminal event with its usage, so the
		// usage is journaled at most once.
		if seq, _ := parseEventSeq(terminal.ID); hasTerminal && seq > cursorSeq(rr.EventCursor) {
			rr.Usage = append(rr.Usage, terminal.Usage...)
			rr.EventCursor = terminal.ID
		}
		usage, cursor = rr.Usage, rr.EventCursor
		return nil
	}); err != nil {
		return fmt.Errorf("persist recovered turn: %w", err)
	}
	r.Status, r.FinalText, r.TurnCompleted, r.Usage, r.EventCursor = statusFinalizing, text, true, usage, cursor
	turn.Cursor = maxCursor(turn.Cursor, cursor)
	return nil
}

// recoveredTurnError journals the usage of a turn that failed unobserved and
// returns the outcome a streamed error event gives: the interrupted-turn
// teardown for a cancelled turn, else the provider's error.
func (o *Orchestrator) recoveredTurnError(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState, ev provider.Event) error {
	if !ev.Cancelled {
		if err := o.postEventTranscript(ctx, r, ev, "error"); err != nil {
			o.logger.Warn("post error transcript of a recovered turn failed", "run", r.ID, "error", err)
		}
	}
	if err := o.journalTerminalUsage(ctx, r, ev); err != nil {
		o.logger.Warn("journal usage of a failed turn failed", "run", r.ID, "error", err)
	} else {
		turn.Cursor = maxCursor(turn.Cursor, r.EventCursor)
	}
	if ev.Cancelled {
		return o.handleInterruptedTurn(ctx, r, sess)
	}
	return fmt.Errorf("orchestrator: provider error for run %q: %s", r.ID, ev.Text)
}

// terminalEventTimeout bounds reading the agent server's last event.
const terminalEventTimeout = 5 * time.Second

// unseenTerminalEvent returns the session's last event when it is a terminal
// event after the run's cursor: the end of a turn that settled unobserved.
func (o *Orchestrator) unseenTerminalEvent(ctx context.Context, r *journal.Run, sess provider.Session) (provider.Event, bool) {
	ectx, cancel := context.WithTimeout(ctx, terminalEventTimeout)
	defer cancel()
	latest, err := sess.LatestEventID(ectx)
	if err != nil {
		o.logger.Debug("read latest event of a recovered turn failed", "run", r.ID, "error", err)
		return provider.Event{}, false
	}
	seq, ok := parseEventSeq(latest)
	if !ok || seq <= cursorSeq(r.EventCursor) {
		return provider.Event{}, false
	}
	events, err := sess.Events(ectx, strconv.FormatInt(seq-1, 10))
	if err != nil {
		o.logger.Debug("read terminal event of a recovered turn failed", "run", r.ID, "error", err)
		return provider.Event{}, false
	}
	select {
	case ev, ok := <-events:
		if ok && ev.ID == latest && (ev.Kind == provider.EventTurnEnd || ev.Kind == provider.EventError) {
			return ev, true
		}
	case <-ectx.Done():
	}
	return provider.Event{}, false
}

// failResumedRun terminally fails a run whose resume failed.
func (o *Orchestrator) failResumedRun(ctx context.Context, r *journal.Run, cause error) error {
	notice := "run failed while resuming after a bridge restart"
	if errors.Is(cause, errStreamLost) {
		// The lost stream already posted its notice.
		notice = ""
	}
	return o.failWithCause(ctx, r, cause, "run could not be resumed after a bridge restart", notice, "resume-failed")
}

// failWithCause terminally fails a run and returns cause, joined with the
// failure-write error when that failed too.
func (o *Orchestrator) failWithCause(ctx context.Context, r *journal.Run, cause error, reason, notice, keySuffix string) error {
	if kept, err := o.keepCompletedTurnAfterRestart(ctx, r); kept {
		return err
	}
	if err := o.failReconciledRun(ctx, r, reason, notice, keySuffix); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

// finalizeRecovered finishes a recovered turn without the
// task-scoped credential: chat artifacts degrade to notices, an issue is
// completed without advancing its status, quick-create (Multica finds the
// created issue by origin), autopilot and doc runs are completed, and a squad
// run fails because neither its comment nor its evaluation endpoint
// deduplicates.
func (o *Orchestrator) finalizeRecovered(ctx context.Context, r *journal.Run, task multicaclient.Task, sess provider.Session, turn *turnState) error {
	output := turn.FinalText
	switch r.Kind {
	case journal.RunKindChat:
		delivered, err := o.deliverArtifacts(ctx, r, task, sess, turn.FinalText, turn.Files)
		if err != nil {
			return err
		}
		output = delivered
	case journal.RunKindSquad:
		return o.failSquadAfterRestart(ctx, r)
	}

	o.reportUsage(ctx, r, task, r.Usage)
	if err := o.multica.CompleteTask(ctx, task, output); err != nil {
		return fmt.Errorf("orchestrator: complete recovered task %q: %w", r.TaskID, err)
	}
	if err := o.markReconciledDone(ctx, r); err != nil {
		return err
	}
	if r.Kind == journal.RunKindIssue {
		o.postIssueRestartNotice(ctx, r)
	}
	return nil
}

// reconcileFinalizing finishes a run whose turn outcome was already committed,
// without re-streaming or replaying a non-idempotent surface write.
func (o *Orchestrator) reconcileFinalizing(ctx context.Context, r *journal.Run) error {
	switch r.Kind {
	case journal.RunKindChat, journal.RunKindIssue, journal.RunKindQuickCreate, journal.RunKindAutopilot, journal.RunKindDoc:
		return o.completeReconciled(ctx, r)
	case journal.RunKindSquad:
		return o.failSquadAfterRestart(ctx, r)
	default:
		return o.markReconciledDone(ctx, r)
	}
}

// completeReconciled completes a chat, issue, quick-create, autopilot or doc
// run with its durable final text (CompleteTask needs no task credential). A
// definitive refusal means the previous process's completion already landed
// before its done mark, so the run is finished rather than failed, and an
// issue skips the restart notice.
func (o *Orchestrator) completeReconciled(ctx context.Context, r *journal.Run) error {
	kind := string(r.Kind)
	fail := func() error {
		return o.failReconciledRun(ctx, r,
			kind+" completion failed after a bridge restart",
			kind+" run failed after a bridge restart", "restart-"+kind)
	}
	task, err := taskFromRun(r)
	if err != nil {
		return fail()
	}
	o.reportUsage(ctx, r, task, r.Usage)
	if err := o.multica.CompleteTask(ctx, task, r.FinalText); err != nil {
		if !definitivelyRefused(err) {
			return fail()
		}
		o.logger.Warn("reconciled completion refused server-side; treating the task as already ended",
			"run", r.ID, "task", r.TaskID, "error", err)
		return o.markReconciledDone(ctx, r)
	}
	if err := o.markReconciledDone(ctx, r); err != nil {
		return err
	}
	if r.Kind == journal.RunKindIssue {
		o.postIssueRestartNotice(ctx, r)
	}
	return nil
}

// postIssueRestartNotice explains why a recovered issue run did not reach
// in_review: the transition needs the task credential a restart lost.
func (o *Orchestrator) postIssueRestartNotice(ctx context.Context, r *journal.Run) {
	_ = o.postRunNotice(ctx, r, "text",
		"issue status was not advanced to in_review after a bridge restart",
		"restart-issue-notice")
}

// failSquadAfterRestart fails a squad run instead of posting its delegation
// comment or evaluation: neither endpoint deduplicates an ambiguous response.
func (o *Orchestrator) failSquadAfterRestart(ctx context.Context, r *journal.Run) error {
	return o.failReconciledRun(ctx, r,
		"squad run could not be delivered after a bridge restart",
		"squad run failed after a bridge restart; no delegation comment or evaluation was posted",
		"restart-squad")
}

// reconcileCancelled completes the teardown a cancelled run may have missed:
// abort, a short settle wait, then suspend.
func (o *Orchestrator) reconcileCancelled(ctx context.Context, r *journal.Run) error {
	if sess, err := o.attachProviderSession(ctx, r); err == nil {
		_ = sess.Abort(ctx)
		_ = o.waitForTerminalFor(ctx, sess, r.EventCursor, min(o.cancelWait, reconcileCancelWait))
		_ = sess.Close(ctx)
	}
	o.suspendAndTouch(ctx, r)
	return nil
}

// markReconciledDone moves a recovered run to done and suspends its task.
func (o *Orchestrator) markReconciledDone(ctx context.Context, r *journal.Run) error {
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.Status = statusDone
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: mark reconciled run %q done: %w", r.ID, err)
	}
	o.metrics.IncRunState("done")
	r.Status = statusDone
	o.suspendAndTouch(ctx, r)
	return nil
}

// failReconciledRun terminally fails a run a restart cannot resume: one error
// transcript, a PAT FailTask and a best-effort suspend. A run that is already
// terminal is left alone and nil is returned.
func (o *Orchestrator) failReconciledRun(ctx context.Context, r *journal.Run, reason, notice, keySuffix string) error {
	if kept, err := o.keepCompletedTurnAfterRestart(ctx, r); kept {
		return err
	}
	// Detached: recovery may have spent the reconcile grace, e.g. waiting on
	// a full worker pool, and the terminal write must still land.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
	defer cancel()
	transitioned, err := o.failTerminalRun(ctx, r, failSpec{
		guarded:      true,
		clearPending: true,
		notice:       notice,
		noticeKey:    keySuffix,
		failReason:   reason,
		suspend:      true,
	})
	if err != nil {
		return fmt.Errorf("orchestrator: fail reconciled run %q: %w", r.ID, err)
	}
	if !transitioned {
		return nil
	}
	r.Status = statusFailed
	r.PendingSubmit = nil
	o.reportUsage(ctx, r, runTask(r), r.Usage)
	return fmt.Errorf("orchestrator: reconciled run %q: %s", r.ID, reason)
}

// keepCompletedTurnAfterRestart completes, instead of failing, a submitting
// or streaming run whose follow-up turn a restart interrupted: the turn it
// completed before is journaled. It reports false for any other run.
func (o *Orchestrator) keepCompletedTurnAfterRestart(ctx context.Context, r *journal.Run) (bool, error) {
	if !r.TurnCompleted || (r.Status != statusSubmitting && r.Status != statusStreaming) {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
	defer cancel()
	o.logger.Warn("follow-up turn interrupted by a bridge restart; completing the turn before it", "run", r.ID)
	if kept, err := o.restoreCompletedTurn(ctx, r, restartSupplementNotice, "restart-supplement"); err != nil || !kept {
		return true, err
	}
	return true, o.reconcileFinalizing(ctx, r)
}

// restoreCompletedTurn moves a run whose follow-up turn failed back to the
// finalizing status its completed turn left, then posts notice, if any. A run
// already terminal is left alone and reports false.
func (o *Orchestrator) restoreCompletedTurn(ctx context.Context, r *journal.Run, notice, noticeKey string) (bool, error) {
	transitioned := false
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		if isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = statusFinalizing
		rr.PendingSubmit = nil
		transitioned = true
		return nil
	}); err != nil {
		return false, fmt.Errorf("orchestrator: keep completed turn of run %q: %w", r.ID, err)
	}
	if !transitioned {
		return false, nil
	}
	r.Status, r.PendingSubmit = statusFinalizing, nil
	if notice == "" {
		return true, nil
	}
	if err := o.postRunNotice(ctx, r, "error", notice, noticeKey); err != nil {
		o.logger.Warn("post completed-turn notice failed", "run", r.ID, "notice", noticeKey, "error", err)
	}
	return true, nil
}

// restartSupplementNotice explains a run completed by keepCompletedTurnAfterRestart.
const restartSupplementNotice = "The bridge restarted during a follow-up turn; the result below is from the turn completed before it."

// suspendAndTouch best-effort suspends the run's task and refreshes its
// activity row, or drops the row when the task does not exist.
func (o *Orchestrator) suspendAndTouch(ctx context.Context, r *journal.Run) {
	if r.ActorName == "" {
		return
	}
	if _, err := o.ax.SuspendTask(ctx, o.axAtespace(), r.ActorName); errors.Is(err, ax.ErrNotFound) {
		_ = o.store.DeleteActorActivity(ctx, r.ActorName)
		return
	}
	_ = o.store.TouchActor(ctx, r.ActorName, time.Now().UTC())
}

// postRunNotice posts one bridge-authored transcript message for a run.
func (o *Orchestrator) postRunNotice(ctx context.Context, r *journal.Run, msgType, content, keySuffix string) error {
	task, err := taskFromRun(r)
	if err != nil {
		task = runTask(r)
	}
	return o.multica.PostTranscript(ctx, task, multicaclient.TranscriptMessage{
		Type:           msgType,
		Content:        content,
		IdempotencyKey: r.TaskID + ":" + keySuffix,
	})
}

// runTask rebuilds the minimal task identity PAT-based calls need.
func runTask(r *journal.Run) multicaclient.Task {
	return multicaclient.Task{
		RunID:       r.ID,
		TaskID:      r.TaskID,
		WorkspaceID: r.WorkspaceID,
		AgentID:     r.AgentID,
		Kind:        string(r.Kind),
		SessionID:   r.ProviderSessionID,
	}
}

// taskFromRun decodes the sanitized task from the journal payload, filling
// identity fields from the run where the payload lacks them.
func taskFromRun(r *journal.Run) (multicaclient.Task, error) {
	var task multicaclient.Task
	if len(r.Payload) == 0 {
		return task, fmt.Errorf("orchestrator: run %q has no task payload", r.ID)
	}
	if err := json.Unmarshal(r.Payload, &task); err != nil {
		return task, fmt.Errorf("orchestrator: decode task payload for run %q: %w", r.ID, err)
	}
	fill := func(dst *string, v string) {
		if *dst == "" {
			*dst = v
		}
	}
	fill(&task.RunID, r.ID)
	fill(&task.TaskID, r.TaskID)
	fill(&task.Kind, string(r.Kind))
	fill(&task.WorkspaceID, r.WorkspaceID)
	fill(&task.AgentID, r.AgentID)
	fill(&task.SessionID, r.ProviderSessionID)
	return task, nil
}

// retrySessionWithBackoff retries a provider session operation with doubling
// backoff, so transient router errors and a still-booting agent server do not
// fail a recoverable run. An error matching stop is returned immediately.
func (o *Orchestrator) retrySessionWithBackoff(ctx context.Context, op func() (provider.Session, error), stop func(error) bool) (provider.Session, error) {
	backoff := o.attachBackoff
	var lastErr error
	for i := range max(o.attachAttempts, 1) {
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

// attachWithRetry re-attaches a provider session with backoff. A session that
// is definitively gone (provider.ErrSessionGone) is not retried.
func (o *Orchestrator) attachWithRetry(ctx context.Context, prov provider.Provider, sessionID string) (provider.Session, error) {
	sess, err := o.retrySessionWithBackoff(ctx, func() (provider.Session, error) {
		return prov.Attach(ctx, sessionID)
	}, func(err error) bool { return errors.Is(err, provider.ErrSessionGone) })
	if err != nil {
		return nil, fmt.Errorf("orchestrator: attach provider session %q: %w", sessionID, err)
	}
	return sess, nil
}

// startWithRetry starts a fresh provider session with backoff.
func (o *Orchestrator) startWithRetry(ctx context.Context, prov provider.Provider, opts provider.SessionOpts) (provider.Session, error) {
	sess, err := o.retrySessionWithBackoff(ctx, func() (provider.Session, error) {
		return prov.Start(ctx, opts)
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: start provider session: %w", err)
	}
	return sess, nil
}

// startOnNewTask starts a session on a task created moments ago, retrying for
// up to newTaskStartWindow while its agent server is not reachable yet.
func (o *Orchestrator) startOnNewTask(ctx context.Context, prov provider.Provider, opts provider.SessionOpts, taskName string) (provider.Session, error) {
	deadline := time.Now().Add(o.newTaskStartWindow)
	for {
		sess, err := o.startWithRetry(ctx, prov, opts)
		if err == nil || ctx.Err() != nil || !time.Now().Before(deadline) {
			return sess, err
		}
		o.logger.Warn("agent server on a new task is not reachable yet; retrying", "task", taskName, "error", err)
	}
}

// attachProviderSession re-attaches to the run's durable provider session; it
// never creates one.
func (o *Orchestrator) attachProviderSession(ctx context.Context, r *journal.Run) (provider.Session, error) {
	if strings.TrimSpace(r.ProviderSessionID) == "" {
		return nil, fmt.Errorf("orchestrator: run %q has no provider session id to attach", r.ID)
	}
	prov, err := o.providerFor(r.Profile, r.ActorName)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: provider for profile %q: %w", r.Profile, err)
	}
	sess, err := o.attachWithRetry(ctx, prov, r.ProviderSessionID)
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
