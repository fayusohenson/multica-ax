package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// BeginReconcile lists the runs a previous process left non-terminal and
// takes their task locks, so a new claim for one of those tasks waits for its
// recovery while other claims proceed. The returned func resumes the runs one
// at a time, releasing each task's lock after the task's last leftover run,
// and must be called exactly once. A restart has no task-scoped credential
// (it is never persisted), so surface writes that need one are never
// replayed. The func's error joins every per-run failure; it is not fatal for
// the server.
func (o *Orchestrator) BeginReconcile(ctx context.Context) (func() error, error) {
	runs, err := o.store.RunsByStatus(ctx, leftoverStatuses...)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: reconcile: list runs: %w", err)
	}
	// Recovered runs are still live, so each counts against MAX_CONCURRENCY
	// until reconciled; taking the slots here, before claiming starts, keeps
	// new claims from over-subscribing. They never wait for a slot.
	releases := make([]func(), len(runs))
	for i := range runs {
		releases[i] = o.slots.force()
	}
	releaseAll := func() {
		for _, release := range releases {
			release()
		}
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
			releaseAll()
			return nil, fmt.Errorf("orchestrator: reconcile: lock task %q: %w", r.ActorName, err)
		}
		unlocks[r.ActorName] = unlock
	}
	return func() error {
		defer releaseAll()
		return o.reconcileRuns(ctx, runs, unlocks, lastRun, releases)
	}, nil
}

func (o *Orchestrator) reconcileRuns(ctx context.Context, runs []journal.Run, unlocks map[string]func(), lastRun map[string]int, releases []func()) error {
	var errs []error
	for i, r := range runs {
		rctx, cancel := o.reconcileContext(ctx, &r)
		err := o.reconcileRun(rctx, &r)
		releases[i]()
		if err != nil {
			o.metrics.IncReconcile("error")
			errs = append(errs, err)
		} else {
			o.metrics.IncReconcile("ok")
		}
		cancel()
		// Reconciliation finishes the run in this pass, so the task token the
		// previous process left in the per-task Secret must not outlive it.
		if r.ActorName != "" {
			if err := o.clearTaskToken(ctx, r.ActorName); err != nil {
				o.logger.Warn("clear task token after reconcile failed", "run", r.ID, "error", err)
			}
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
	if !r.Deadline.After(time.Now()) {
		return context.WithTimeout(ctx, reconcileExpiredGrace)
	}
	return context.WithDeadline(ctx, r.Deadline)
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
		crashed, err := o.handleCrash(ctx, r)
		if err != nil {
			return ignoreRemoteTermination(err)
		}
		if r.Status == statusDone || r.Status == statusFailed || (crashed && r.Status == statusCancelled) {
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

// Failures of runs a restart cannot resume.
var (
	failDeadlineRestart = failure{
		reason: "deadline exceeded", notice: "run deadline exceeded after a bridge restart", key: "deadline",
	}
	failNotStarted = failure{
		reason: "bridge restarted before the run started; trigger it again",
		notice: "bridge restarted before the run started; trigger it again", key: "restarted",
	}
	failSubmitMissing = failure{
		reason: "submission state missing after restart", notice: "submission state missing after a bridge restart", key: "missing-submit",
	}
	failAttach = failure{
		reason: "provider session unavailable after restart", notice: "provider session unavailable after a bridge restart", key: "attach",
	}
	failCrashed = failure{
		reason: "task crashed while the bridge was down; trigger it again",
		notice: "run failed because its task crashed while the bridge was down; trigger it again", key: "crash-failed",
	}
)

// resumeFailure fails a run whose resume failed; a lost stream already posted
// its notice.
func resumeFailure(cause error) failure {
	f := failure{reason: "run could not be resumed after a bridge restart", notice: "run failed while resuming after a bridge restart", key: "resume-failed"}
	if errors.Is(cause, errStreamLost) {
		f.notice = ""
	}
	return f
}

// reconcileClaimed fails a run that never started: without the task
// credential its turn cannot be submitted, so Multica must trigger it again.
func (o *Orchestrator) reconcileClaimed(ctx context.Context, r *journal.Run) error {
	if !r.Deadline.After(time.Now()) {
		return o.failRecovered(ctx, r, failDeadlineRestart, nil)
	}
	return o.failRecovered(ctx, r, failNotStarted, nil)
}

// reconcileSubmitting resolves the previous process's submission without
// ever resending it: the session's latest turn tells whether it landed.
func (o *Orchestrator) reconcileSubmitting(ctx context.Context, r *journal.Run) error {
	if r.PendingSubmit == nil {
		return o.failRecovered(ctx, r, failSubmitMissing, nil)
	}
	sess, err := o.attachSession(ctx, r)
	if err != nil {
		return o.failRecovered(ctx, r, failAttach, nil)
	}
	defer func() { _ = sess.Close(ctx) }()

	if turn := sess.Opened().Turn; turn == nil || turn.PromptID != r.PendingSubmit.PromptID {
		// A follow-up's interruption completes the turn before it instead.
		return o.failRecovered(ctx, r, failUnconfirmed, nil)
	}
	if err := o.markStreaming(ctx, r); err != nil {
		return err
	}
	return o.streamAndFinalize(ctx, r, sess)
}

// reconcileStreaming re-attaches to the provider session and resumes the
// stream from the durable cursor, so reported events are not posted again.
func (o *Orchestrator) reconcileStreaming(ctx context.Context, r *journal.Run) error {
	sess, err := o.attachSession(ctx, r)
	if err != nil {
		return o.failRecovered(ctx, r, failAttach, nil)
	}
	defer func() { _ = sess.Close(ctx) }()
	return o.streamAndFinalize(ctx, r, sess)
}

// streamAndFinalize runs the streaming tail of a resumed run. The turn is
// probed first: an idle agent loop means it settled while away and is
// finalized from the end the agent server recorded; otherwise it is streamed live from the
// durable cursor. Any failure is terminal for the run.
func (o *Orchestrator) streamAndFinalize(ctx context.Context, r *journal.Run, sess Session) error {
	turn := &turnState{Cursor: r.EventCursor, FinalText: r.FinalText}

	ended, err := o.turnEndedWhileAway(ctx, sess)
	if err != nil {
		return o.failRecovered(ctx, r, resumeFailure(err), err)
	}
	if ended {
		return o.finalizeTurnEndedWhileAway(ctx, r, sess, turn)
	}

	if err := o.streamLoop(ctx, r, sess, turn); err != nil {
		if isRemoteTermination(err) {
			return err
		}
		return o.failRecovered(ctx, r, resumeFailure(err), err)
	}
	if err := o.finalize(ctx, r, runTask(r), sess, turn, false); err != nil {
		return o.failRecovered(ctx, r, resumeFailure(err), err)
	}
	return nil
}

// finalizeTurnEndedWhileAway persists and completes a turn that settled while
// the bridge was down. The persisted finalizing state makes a second crash
// re-enter through reconcileFinalizing.
func (o *Orchestrator) finalizeTurnEndedWhileAway(ctx context.Context, r *journal.Run, sess Session, turn *turnState) error {
	if err := o.persistRecoveredTurn(ctx, r, sess, turn); err != nil {
		if isRemoteTermination(err) {
			return err
		}
		return o.failRecovered(ctx, r, resumeFailure(err), err)
	}
	return o.finalize(ctx, r, runTask(r), sess, turn, false)
}

// turnEndedWhileAway probes the agent loop: an idle return means the turn
// settled while the bridge was down; probe expiry means it is still running.
func (o *Orchestrator) turnEndedWhileAway(ctx context.Context, sess Session) (bool, error) {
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

// persistRecoveredTurn durably commits a turn that settled without the stream
// delivering its terminal event, from the terminal event the agent server
// recorded as the turn's end: a turn_end commits status finalizing, an error
// is the outcome a streamed one gives. A remote termination wins over it.
// Failing or completing the run is the caller's job.
func (o *Orchestrator) persistRecoveredTurn(ctx context.Context, r *journal.Run, sess Session, turn *turnState) error {
	if err := o.checkTaskStatus(ctx, r, sess); err != nil {
		return err
	}
	info, err := sess.Info(ctx)
	if err != nil {
		return fmt.Errorf("read the settled turn: %w", err)
	}
	if info.Turn == nil || info.Turn.End == nil {
		return errors.New("the agent loop is idle but the agent server recorded no end for the turn")
	}
	if end := *info.Turn.End; end.Kind != agentapi.EventTurnEnd {
		return o.recoveredTurnError(ctx, r, sess, turn, end)
	}
	return o.commitTurnEnd(ctx, r, *info.Turn.End, turn)
}

// recoveredTurnError journals the usage of a turn that failed unobserved and
// returns the outcome a streamed error event gives: the interrupted-turn
// teardown for a cancelled turn, else the provider's error.
func (o *Orchestrator) recoveredTurnError(ctx context.Context, r *journal.Run, sess Session, turn *turnState, ev agentapi.Event) error {
	if !ev.Cancelled {
		if err := o.postEventTranscript(ctx, r, ev, multicaclient.MessageError); err != nil {
			o.logger.Warn("post error transcript of a recovered turn failed", "run", r.ID, "error", err)
		}
	}
	if err := o.commitTerminal(ctx, r, ev, nil); err != nil {
		o.logger.Warn("journal usage of a failed turn failed", "run", r.ID, "error", err)
	} else {
		turn.Cursor = maxCursor(turn.Cursor, r.EventCursor)
	}
	if ev.Cancelled {
		return o.handleInterruptedTurn(ctx, r, sess)
	}
	return fmt.Errorf("orchestrator: provider error for run %q: %s", r.ID, ev.Text)
}

// reconcileFinalizing completes a run whose turn outcome was already
// committed with its durable final text, without re-streaming or replaying a
// non-idempotent surface write (CompleteTask needs no task credential). A
// definitive refusal means the previous process's completion already landed
// before its done mark, so the run is finished rather than failed, and an
// issue skips the restart notice.
func (o *Orchestrator) reconcileFinalizing(ctx context.Context, r *journal.Run) error {
	err := o.finalize(ctx, r, runTask(r), nil, &turnState{FinalText: r.FinalText}, false)
	if !errors.Is(err, errNotCompleted) {
		return err
	}
	if definitivelyRefused(err) {
		o.logger.Warn("reconciled completion refused server-side; treating the task as already ended",
			"run", r.ID, "error", err)
		return o.markDone(ctx, r)
	}
	return o.failRecovered(ctx, r, failure{
		reason: r.Kind + " completion failed after a bridge restart",
		notice: r.Kind + " run failed after a bridge restart",
		key:    "restart-" + r.Kind,
	}, nil)
}

// reconcileCancelled completes the teardown a cancelled run may have missed:
// abort, a short settle wait, then suspend.
func (o *Orchestrator) reconcileCancelled(ctx context.Context, r *journal.Run) error {
	if sess, err := o.attachSession(ctx, r); err == nil {
		if err := sess.Abort(ctx); err != nil {
			o.logger.Warn("abort cancelled turn after restart failed", "run", r.ID, "error", err)
		}
		wctx, cancel := context.WithTimeout(ctx, o.cancelWait)
		if err := sess.WaitIdle(wctx); err != nil {
			o.logger.Warn("cancelled turn did not settle after restart; suspending anyway", "run", r.ID, "error", err)
		}
		cancel()
		_ = sess.Close(ctx)
	}
	o.suspendAndTouch(ctx, r)
	return nil
}

// failRecovered terminally fails a run a restart cannot finish (see fail)
// and, since no claim loop reports it, reports f.reason via FailTask. A
// follow-up turn's interruption completes the turn before it instead. It
// returns cause joined with the failure, or just cause when the run was
// already terminal.
func (o *Orchestrator) failRecovered(ctx context.Context, r *journal.Run, f failure, cause error) error {
	if kept, err := o.keepCompletedTurnAfterRestart(ctx, r); kept {
		return err
	}
	transitioned, err := o.fail(ctx, r, f.notice, f.key)
	switch {
	case err != nil:
		return errors.Join(cause, fmt.Errorf("orchestrator: fail reconciled run %q: %w", r.ID, err))
	case !transitioned:
		return cause
	}
	o.reportFailure(ctx, r, f.reason)
	o.reportUsage(ctx, r)
	return errors.Join(cause, fmt.Errorf("orchestrator: reconciled run %q: %s", r.ID, f.reason))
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
	if err := o.update(ctx, r, func(rr *journal.Run) error {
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
	if notice == "" {
		return true, nil
	}
	if err := o.postRunNotice(ctx, r, multicaclient.MessageError, notice, noticeKey); err != nil {
		o.logger.Warn("post completed-turn notice failed", "run", r.ID, "notice", noticeKey, "error", err)
	}
	return true, nil
}

// restartSupplementNotice explains a run completed by keepCompletedTurnAfterRestart.
const restartSupplementNotice = "The bridge restarted during a follow-up turn; the result below is from the turn completed before it."

// retrySessionWithBackoff retries a provider session operation with doubling
// backoff, so transient router errors and a still-booting agent server do not
// fail a recoverable run. An error matching stop is returned immediately.
func (o *Orchestrator) retrySessionWithBackoff(ctx context.Context, op func() (Session, error), stop func(error) bool) (Session, error) {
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
// is definitively gone (agentclient.ErrSessionGone) is not retried, nor is a 401:
// the task holds another key's token.
func (o *Orchestrator) attachWithRetry(ctx context.Context, agent Agent, sessionID string) (Session, error) {
	sess, err := o.retrySessionWithBackoff(ctx, func() (Session, error) {
		return agent.Attach(ctx, sessionID)
	}, func(err error) bool {
		return errors.Is(err, agentclient.ErrSessionGone) || agentclient.IsUnauthorized(err)
	})
	if err != nil {
		return nil, fmt.Errorf("orchestrator: attach provider session %q: %w", sessionID, err)
	}
	return sess, nil
}

func (o *Orchestrator) startWithRetry(ctx context.Context, agent Agent, req agentapi.CreateSessionRequest) (Session, error) {
	sess, err := o.retrySessionWithBackoff(ctx, func() (Session, error) {
		return agent.Start(ctx, req)
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: start provider session: %w", err)
	}
	return sess, nil
}

// startOnNewTask starts a session on a task created moments ago, retrying for
// up to newTaskStartWindow while its agent server is not reachable yet.
func (o *Orchestrator) startOnNewTask(ctx context.Context, agent Agent, req agentapi.CreateSessionRequest, taskName string) (Session, error) {
	deadline := time.Now().Add(o.newTaskStartWindow)
	for {
		sess, err := o.startWithRetry(ctx, agent, req)
		if err == nil || ctx.Err() != nil || !time.Now().Before(deadline) {
			return sess, err
		}
		o.logger.Warn("agent server on a new task is not reachable yet; retrying", "task", taskName, "error", err)
	}
}

// attachSession re-attaches to the run's durable session; it never creates
// one.
func (o *Orchestrator) attachSession(ctx context.Context, r *journal.Run) (Session, error) {
	if strings.TrimSpace(r.ProviderSessionID) == "" {
		return nil, fmt.Errorf("orchestrator: run %q has no provider session id to attach", r.ID)
	}
	agent, err := o.agentFor(r.ActorName)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: agent server of task %q: %w", r.ActorName, err)
	}
	sess, err := o.attachWithRetry(ctx, agent, r.ProviderSessionID)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: attach provider session for run %q: %w", r.ID, err)
	}
	return sess, nil
}
