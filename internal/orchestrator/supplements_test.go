package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/prompt"
)

type supplementAck struct {
	commentID string
	delivered bool
	reason    string
}

func (f *fakeMultica) ClaimSupplement(ctx context.Context, _ multicaclient.Task) (*multicaclient.Supplement, error) {
	f.mu.Lock()
	f.supplementClaims++
	f.supplementDeadline, _ = ctx.Deadline()
	var s *multicaclient.Supplement
	err := f.supplementErr
	if err == nil && len(f.supplements) > 0 {
		s = &f.supplements[0]
		f.supplements = f.supplements[1:]
	}
	ch := f.supplementClaimed
	f.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return s, err
}

func (f *fakeMultica) AckSupplement(_ context.Context, _ multicaclient.Task, commentID string, delivered bool, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.supplementAcks = append(f.supplementAcks, supplementAck{commentID: commentID, delivered: delivered, reason: reason})
	return nil
}

func (f *fakeMultica) supplementClaimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.supplementClaims
}

func (f *fakeMultica) supplementAckSnapshot() []supplementAck {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]supplementAck(nil), f.supplementAcks...)
}

// supplementTask is a capable issue task without repos, so the first Events
// call streams the task turn.
func supplementTask() multicaclient.Task {
	task := issueTask()
	task.Repos = nil
	task.SupplementCapable = true
	return task
}

var guidance = multicaclient.Supplement{CommentID: "c-1", AuthorType: "member", AuthorName: "Ada", Content: "also fix the docs"}

// firstTurn streams events once the poller has claimed, so the supplement is
// queued before the turn ends.
func firstTurn(h *harness, events ...agentapi.Event) {
	ch := make(chan agentapi.Event)
	h.prov.sess.eventsCh = ch
	go func() {
		<-h.mc.supplementClaimed
		for _, ev := range events {
			ch <- ev
		}
	}()
}

func TestHandleTask_DeliversSupplementAtTurnBoundary(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)

	usage := []agentapi.Usage{{Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5}}
	firstTurn(h, msg("1", "first answer"), agentapi.Event{ID: "2", Kind: agentapi.EventTurnEnd, Text: "first answer", Usage: usage})
	second := make(chan agentapi.Event, 2)
	second <- msg("3", "second answer")
	second <- agentapi.Event{ID: "4", Kind: agentapi.EventTurnEnd, Text: "second answer", Usage: usage}
	h.prov.sess.extraCh = []<-chan agentapi.Event{second}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Equal(t, prompt.Supplements([]multicaclient.Supplement{guidance}), prompts[1])
	require.Equal(t, []supplementAck{{commentID: "c-1", delivered: true}}, h.mc.supplementAckSnapshot())

	var texts []string
	for _, tr := range h.mc.transcriptSnapshot() {
		if tr.msg.Type == "text" {
			texts = append(texts, tr.msg.Content)
		}
	}
	require.Equal(t, []string{"first answer", "second answer"}, texts)

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "second answer", completions[0].output)
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 20, OutputTokens: 10},
	}, reports[0].entries)

	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, "4", r.EventCursor)
	require.Equal(t, append(slices.Clone(usage), usage...), r.Usage, "both turns' usage is journaled")
}

// A follow-up turn that ends without text keeps the completed turn's answer.
func TestHandleTask_EmptySupplementTurnKeepsCompletedAnswer(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)

	firstTurn(h, msg("1", "first answer"), agentapi.Event{ID: "2", Kind: agentapi.EventTurnEnd, Text: "first answer"})
	second := make(chan agentapi.Event, 1)
	second <- agentapi.Event{ID: "3", Kind: agentapi.EventTurnEnd}
	h.prov.sess.extraCh = []<-chan agentapi.Event{second}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, "first answer", r.FinalText)
}

func TestHandleTask_FailedTurnAcksQueuedSupplements(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)
	firstTurn(h, agentapi.Event{ID: "1", Kind: agentapi.EventError, Text: "model exploded"})

	require.ErrorContains(t, orch.HandleTask(context.Background(), task), "model exploded")

	require.Len(t, h.prov.sess.promptSnapshot(), 1)
	require.Equal(t, []supplementAck{{commentID: "c-1", reason: multicaclient.SupplementTurnEnded}}, h.mc.supplementAckSnapshot())
}

func TestHandleTask_NonCapableRunNeverPolls(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.supplementInterval = time.Millisecond
	task := supplementTask()
	task.SupplementCapable = false
	h.mc.supplements = []multicaclient.Supplement{guidance}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Zero(t, h.mc.supplementClaimCount())
	require.Len(t, h.prov.sess.promptSnapshot(), 1)
}

func TestPollSupplements_StopsWhenUnavailable(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.supplementInterval = time.Millisecond
	h.mc.supplementErr = &multicaclient.APIError{Status: http.StatusPreconditionFailed}
	task := supplementTask()
	q, release := orch.registerSupplements(task.TaskID)
	defer release()

	stop := orch.pollSupplements(context.Background(), task, q)
	require.Eventually(t, q.isUnavailable, 2*time.Second, time.Millisecond)
	require.Never(t, func() bool { return h.mc.supplementClaimCount() > 1 }, 20*time.Millisecond, time.Millisecond)
	stop()

	orch.pollSupplements(context.Background(), task, q)()
	require.Equal(t, 1, h.mc.supplementClaimCount(), "a later turn does not poll again")
}

func TestWakeSupplements_ClaimsImmediately(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.supplementInterval = time.Hour
	h.mc.supplementClaimed = make(chan struct{}, 1)
	task := supplementTask()
	q, release := orch.registerSupplements(task.TaskID)
	defer release()

	stop := orch.pollSupplements(context.Background(), task, q)
	defer stop()
	<-h.mc.supplementClaimed
	orch.WakeSupplements("other-task")
	orch.WakeSupplements(task.TaskID)
	select {
	case <-h.mc.supplementClaimed:
	case <-time.After(2 * time.Second):
		t.Fatal("wake did not trigger a claim")
	}
	require.Equal(t, 2, h.mc.supplementClaimCount())
}

func TestClaimSupplements_BoundsEachClaim(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	q, release := orch.registerSupplements(task.TaskID)
	defer release()

	start := time.Now()
	require.True(t, orch.claimSupplements(context.Background(), nil, task, q))
	h.mc.mu.Lock()
	deadline := h.mc.supplementDeadline
	h.mc.mu.Unlock()
	require.WithinRange(t, deadline, start, time.Now().Add(supplementClaimTimeout))
}

// A supplement that becomes pending after the turn's last poll is still
// claimed at the turn boundary and delivered.
func TestHandleTask_ClaimsSupplementAfterTurnEnd(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.supplementInterval = time.Hour
	task := supplementTask()
	h.mc.supplementClaimed = make(chan struct{}, 1)

	first := make(chan agentapi.Event)
	h.prov.sess.eventsCh = first
	go func() {
		<-h.mc.supplementClaimed
		h.mc.mu.Lock()
		h.mc.supplements = []multicaclient.Supplement{guidance}
		h.mc.mu.Unlock()
		first <- msg("1", "first answer")
		first <- turnEndText("2", "first answer")
	}()
	second := make(chan agentapi.Event, 2)
	second <- msg("3", "second answer")
	second <- turnEndText("4", "second answer")
	h.prov.sess.extraCh = []<-chan agentapi.Event{second}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Equal(t, prompt.Supplements([]multicaclient.Supplement{guidance}), prompts[1])
	require.Equal(t, []supplementAck{{commentID: "c-1", delivered: true}}, h.mc.supplementAckSnapshot())
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "second answer", completions[0].output)
}

// supplementNotices returns the contents of the run notices posted under key.
func supplementNotices(h *harness, task multicaclient.Task, key string) []string {
	var notices []string
	for _, tr := range h.mc.transcriptSnapshot() {
		if tr.msg.IdempotencyKey == task.TaskID+":"+key {
			notices = append(notices, tr.msg.Content)
		}
	}
	return notices
}

// A follow-up whose submission no send confirms is acked as a timeout
// with a notice, and the completed turn finalizes the run without the
// unconfirmed-submission teardown.
func TestHandleTask_SupplementSubmitFailureCompletesRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	m := withMetrics(orch)
	orch.submitInterval = time.Millisecond
	orch.submitAttempts = 1
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)
	h.prov.sess.sendErrs = []error{nil, errors.New("transport failed")}
	firstTurn(h, msg("1", "first answer"), turnEndText("2", "first answer"))

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Len(t, h.prov.sess.promptSnapshot(), 2)
	require.Equal(t, []supplementAck{{commentID: "c-1", reason: multicaclient.SupplementTimeout}}, h.mc.supplementAckSnapshot())
	require.Equal(t, []string{"A follow-up comment could not be delivered to the agent; it was recorded as undelivered."},
		supplementNotices(h, task, "supplement-undelivered"))
	require.Empty(t, supplementNotices(h, task, "submission-unconfirmed"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
	require.Empty(t, h.mc.failedSnapshot())
	require.Equal(t, map[string]int{"done": 1}, m.runStates())
	var suspends int
	for _, call := range sub.callSnapshot() {
		if call == "SuspendTask" {
			suspends++
		}
	}
	require.Equal(t, 1, suspends, "only finalize suspends the task")
	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Nil(t, r.PendingSubmit)
}

// A follow-up that is never sent is acked as rejected.
func TestHandleTask_SupplementSendFailureAcksRejected(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)
	firstTurn(h, msg("1", "first answer"), turnEndText("2", "first answer"))

	orch.store = &failSecondSubmitStore{Store: h.store}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Len(t, h.prov.sess.promptSnapshot(), 1)
	require.Equal(t, []supplementAck{{commentID: "c-1", reason: multicaclient.SupplementProviderRejected}}, h.mc.supplementAckSnapshot())
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
}

// A follow-up turn still running at the run deadline finalizes the turn
// completed before it, on a context that outlives the deadline.
func TestHandleTask_SupplementTurnAtDeadlineCompletesPriorTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)
	firstTurn(h, msg("1", "first answer"), turnEndText("2", "first answer"))
	h.prov.sess.extraCh = []<-chan agentapi.Event{make(chan agentapi.Event)}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	require.NoError(t, orch.HandleTask(ctx, task))

	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.Len(t, h.prov.sess.promptSnapshot(), 2)
	require.Equal(t, []string{"The follow-up turn failed; the result below is from the turn completed before it."},
		supplementNotices(h, task, "supplement-turn-failed"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
	require.Empty(t, h.mc.failedSnapshot())
	require.NoError(t, sub.suspendCtxErr(0), "finalize suspends on a live context")
	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
}

// A follow-up turn that fails finalizes the turn completed before it, with a
// notice, instead of failing the run.
func TestHandleTask_FailedSupplementTurnCompletesPriorTurn(t *testing.T) {
	h := newHarness(t, usageConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)

	usage := []agentapi.Usage{{Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5}}
	firstTurn(h, msg("1", "first answer"), agentapi.Event{ID: "2", Kind: agentapi.EventTurnEnd, Text: "first answer", Usage: usage})
	second := make(chan agentapi.Event, 2)
	second <- msg("3", "partial answer")
	second <- agentapi.Event{ID: "4", Kind: agentapi.EventError, Text: "model exploded", Usage: usage}
	h.prov.sess.extraCh = []<-chan agentapi.Event{second}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Len(t, h.prov.sess.promptSnapshot(), 2)
	var notices []string
	for _, tr := range h.mc.transcriptSnapshot() {
		if tr.msg.IdempotencyKey == task.TaskID+":supplement-turn-failed" {
			notices = append(notices, tr.msg.Content)
		}
	}
	require.Equal(t, []string{"The follow-up turn failed; the result below is from the turn completed before it."}, notices)
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
	require.Empty(t, h.mc.failedSnapshot())

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1, "the run's outcome reports once")
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 20, OutputTokens: 10},
	}, reports[0].entries, "the follow-up's partial usage is billed")

	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, "first answer", r.FinalText)
}

// A remote cancellation during a follow-up turn stays a remote termination.
func TestHandleTask_CancelledSupplementTurnCancelsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)

	firstTurn(h, msg("1", "first answer"), turnEndText("2", "first answer"))
	second := make(chan agentapi.Event)
	h.prov.sess.extraCh = []<-chan agentapi.Event{second}
	go func() {
		for h.prov.sess.promptCount() < 2 {
			time.Sleep(time.Millisecond)
		}
		h.mc.setTaskStatus("cancelled")
		second <- agentapi.Event{ID: "3", Kind: agentapi.EventError, Text: "user", Cancelled: true}
	}()

	err := orch.HandleTask(context.Background(), task)
	require.ErrorIs(t, err, errRunCancelled)
	require.True(t, isRemoteTermination(err))

	require.Empty(t, h.mc.completionSnapshot())
	require.Empty(t, h.mc.failedSnapshot())
	require.Len(t, h.mc.cancelAckSnapshot(), 1)
	for _, tr := range h.mc.transcriptSnapshot() {
		require.NotEqual(t, task.TaskID+":supplement-turn-failed", tr.msg.IdempotencyKey)
	}
	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, r.Status)
}

// A run another owner already ended, such as the wedged-run watchdog, is never
// moved back to finalizing to complete its earlier turn.
func TestKeepCompletedTurn_LeavesTerminalRun(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := supplementTask()
	r := streamingRun(t, h, task, "2")
	require.NoError(t, h.store.UpdateRun(context.Background(), r.ID, func(rr *journal.Run) error {
		rr.Status = statusFailed
		return nil
	}))

	_, cancel, kept := orch.keepCompletedTurn(context.Background(), &r, "notice", "supplement-turn-failed")
	defer cancel()
	require.False(t, kept)
	require.Empty(t, supplementNotices(h, task, "supplement-turn-failed"))
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
}

// A follow-up turn whose stream is lost finalizes the turn completed before
// it, as a restart does; the loss notice is the only one posted.
func TestHandleTask_LostSupplementStreamCompletesPriorTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.attachBackoff = time.Millisecond
	orch.streamReconnect = 100 * time.Millisecond
	task := supplementTask()
	h.mc.supplements = []multicaclient.Supplement{guidance}
	h.mc.supplementClaimed = make(chan struct{}, 1)
	firstTurn(h, msg("1", "first answer"), turnEndText("2", "first answer"))
	second := make(chan agentapi.Event)
	close(second)
	h.prov.sess.extraCh = []<-chan agentapi.Event{second}
	h.prov.sess.eventsErrs = append([]error{nil, nil}, slices.Repeat([]error{errors.New("router: 503")}, 1000)...)

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Len(t, h.prov.sess.promptSnapshot(), 2)
	requireWorkerLostNotice(t, h, task)
	require.Empty(t, supplementNotices(h, task, "supplement-turn-failed"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
	require.Empty(t, h.mc.failedSnapshot())
	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
}

// failSecondSubmitStore fails the second submission-intent write, so the
// follow-up is never sent.
type failSecondSubmitStore struct {
	journal.Store
	submits int
}

func (s *failSecondSubmitStore) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	return s.Store.UpdateRun(ctx, id, func(r *journal.Run) error {
		if err := fn(r); err != nil {
			return err
		}
		if r.Status == statusSubmitting && r.PendingSubmit != nil {
			if s.submits++; s.submits > 1 {
				return errors.New("journal: simulated submission-intent failure")
			}
		}
		return nil
	})
}
