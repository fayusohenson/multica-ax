package orchestrator

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/google/ax/pkg/apis/v1alpha1"

	"github.com/fayusohenson/multica-ax/internal/ax/axtest"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// repoless strips the repository so HandleTask skips the bootstrap clone.
func repoless(task multicaclient.Task) multicaclient.Task {
	task.Repos = nil
	return task
}

// claimTask is a minimal repo-less issue claim.
func claimTask(id string) multicaclient.Task {
	return multicaclient.Task{
		RunID: "run-" + id, TaskID: "task-" + id, WorkspaceID: "ws-1",
		AgentID: "agent-1", RuntimeID: "rt-test", Kind: "issue", IssueID: "issue-" + id,
		AuthToken: "mat_supersecret",
	}
}

// streamingRun seeds a streaming run at cursor and returns the durable copy.
func streamingRun(t *testing.T, h *harness, task multicaclient.Task, cursor string) journal.Run {
	t.Helper()
	r := seedRun(t, h, task, "fp", "sess-1")
	require.NoError(t, h.store.UpdateRun(context.Background(), r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = cursor
		return nil
	}))
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	return got
}

func msg(id, text string) provider.Event {
	return provider.Event{ID: id, Kind: provider.EventMessagePart, Text: text}
}

func turnEnd(id string) provider.Event {
	return provider.Event{ID: id, Kind: provider.EventTurnEnd}
}

// turnEndText is a turn_end carrying the turn's answer, as the agent server
// sends it.
func turnEndText(id, text string) provider.Event {
	return provider.Event{ID: id, Kind: provider.EventTurnEnd, Text: text}
}

func TestStreamLoop_PostsTranscriptsInOrder(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		msg("1", "first"),
		{ID: "2", Kind: provider.EventThinking, Text: "pondering"},
		{ID: "3", Kind: provider.EventToolCall, Text: `{"path":"a.txt"}`, CallID: "call-1", Tool: "read", Input: map[string]any{"path": "a.txt"}},
		{ID: "4", Kind: provider.EventToolResult, Text: "ok", CallID: "call-1", Tool: "read"},
		turnEnd("5"),
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 4)
	require.Equal(t, []string{"task-1:sess-1:1", "task-1:sess-1:2", "task-1:sess-1:3", "task-1:sess-1:4"}, []string{
		posts[0].msg.IdempotencyKey, posts[1].msg.IdempotencyKey, posts[2].msg.IdempotencyKey, posts[3].msg.IdempotencyKey,
	})
	require.Equal(t, []string{"text", "thinking", "tool_use", "tool_result"}, []string{
		posts[0].msg.Type, posts[1].msg.Type, posts[2].msg.Type, posts[3].msg.Type,
	})
	// Thinking never joins the final answer.
	require.Equal(t, "first", posts[0].msg.Content)
	require.Equal(t, "pondering", posts[1].msg.Content)
	require.Equal(t, "", posts[2].msg.Content)
	require.Equal(t, "read", posts[2].msg.Tool)
	require.Equal(t, "call-1", posts[2].msg.CallID)
	require.Equal(t, map[string]any{"path": "a.txt"}, posts[2].msg.Input)
	require.Equal(t, "", posts[3].msg.Content)
	require.Equal(t, "ok", posts[3].msg.Output)
	require.Equal(t, "read", posts[3].msg.Tool)
	require.Equal(t, "call-1", posts[3].msg.CallID)
	require.Empty(t, turn.FinalText, "the answer comes only from turn_end")
	require.Equal(t, statusFinalizing, r.Status)
	require.Equal(t, "5", turn.Cursor)
}

// The agent server computes the answer; a turn ending on a tool call keeps
// the text before it.
func TestStreamLoop_FinalTextIsTurnEndText(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")

	h.prov.sess.events = []provider.Event{
		msg("1", "the reply"),
		{ID: "2", Kind: provider.EventToolCall, CallID: "call-1", Tool: "multica"},
		{ID: "3", Kind: provider.EventToolResult, Text: "ok", CallID: "call-1", Tool: "multica"},
		turnEndText("4", "the reply"),
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Equal(t, "the reply", turn.FinalText)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "the reply", got.FinalText)
}

func TestStreamLoop_TurnEndTextWins(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")

	h.prov.sess.events = []provider.Event{
		msg("1", "streamed"),
		{ID: "2", Kind: provider.EventTurnEnd, Text: "authoritative"},
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Equal(t, "authoritative", turn.FinalText)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "authoritative", got.FinalText)
}

func TestStreamLoop_CompletionRequiresTurnEnd(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")

	stalled := make(chan provider.Event, 1)
	stalled <- msg("1", "partial answer")
	h.prov.sess.eventsCh = stalled
	turn := &turnState{}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- orch.streamLoop(ctx, &r, h.prov.sess, turn) }()

	require.Eventually(t, func() bool {
		return len(h.mc.transcriptSnapshot()) == 1
	}, 2*time.Second, time.Millisecond, "the partial message must be reported before cancellation")
	cancel()

	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, statusStreaming, r.Status, "a message_part alone must not complete a turn")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NotEqual(t, statusFinalizing, got.Status, "a message_part alone must not complete a run")
	require.Equal(t, "1", got.EventCursor, "the successfully reported event stays durable")
}

func TestStreamLoop_DoesNotDuplicateAfterReplay(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "2")

	// The stream re-delivers the already-seen prefix after a restart.
	h.prov.sess.events = []provider.Event{
		msg("1", "one"),
		msg("2", "two"),
		msg("3", "three"),
		msg("4", "four"),
		turnEndText("5", "one\ntwo\nthree\nfour"),
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 2, "events at or below the durable cursor must be skipped")
	require.Equal(t, "task-1:sess-1:3", posts[0].msg.IdempotencyKey)
	require.Equal(t, "task-1:sess-1:4", posts[1].msg.IdempotencyKey)
	require.Equal(t, "one\ntwo\nthree\nfour", turn.FinalText, "the answer is turn_end's, not the replayed parts'")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "5", got.EventCursor)
}

type cursorCountingStore struct {
	journal.Store
	mu     sync.Mutex
	writes int
}

func (s *cursorCountingStore) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	before, _ := s.Run(ctx, id)
	if err := s.Store.UpdateRun(ctx, id, fn); err != nil {
		return err
	}
	after, err := s.Run(ctx, id)
	if err != nil {
		return err
	}
	if after.EventCursor != before.EventCursor {
		s.mu.Lock()
		s.writes++
		s.mu.Unlock()
	}
	return nil
}

func (s *cursorCountingStore) cursorWrites() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

func TestStreamLoop_CursorFlushIsBatched(t *testing.T) {
	h := newHarness(t, testConfig())
	counting := &cursorCountingStore{Store: h.store}
	orch := h.orchestrator(axtest.New())
	orch.store = counting
	// A generous interval makes batching deterministic without sleeps.
	orch.cursorFlushInterval = time.Second

	r := journal.Run{
		ID: "run-1", TaskID: "task-1", Kind: "issue", Profile: "default",
		Payload: []byte(`{}`), Status: statusStreaming, Deadline: time.Now().Add(time.Hour),
	}
	require.NoError(t, counting.CreateRun(context.Background(), r))

	h.prov.sess.events = []provider.Event{
		msg("1", "one"), msg("2", "two"), msg("3", "three"), msg("4", "four"),
		turnEndText("5", "one\ntwo\nthree\nfour"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	got, err := counting.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "5", got.EventCursor, "the final cursor must be the last event")
	require.LessOrEqual(t, counting.cursorWrites(), 2)
}

func TestStreamLoop_ErrorEventFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())

	h.prov.sess.events = []provider.Event{
		msg("1", "working"),
		{ID: "2", Kind: provider.EventError, Text: "model exploded"},
	}

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "model exploded")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	require.Equal(t, "2", r.EventCursor)

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 2)
	require.Equal(t, "text", posts[0].msg.Type)
	require.Equal(t, "error", posts[1].msg.Type)
	require.Equal(t, "model exploded", posts[1].msg.Content)
	require.Equal(t, "task-1:sess-1:2", posts[1].msg.IdempotencyKey)

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "SuspendTask")
}

func TestStreamLoop_ErrorEventReusingLastSeqStillFails(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	// A synthetic read-failure event reuses the last durable seq.
	h.prov.sess.events = []provider.Event{
		msg("5", "working"),
		{ID: "5", Kind: provider.EventError, Text: "event stream read failed"},
	}
	turn := &turnState{}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "event stream read failed")
	require.Equal(t, "5", turn.Cursor)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "5", got.EventCursor)
}

// A synthetic error reusing the baseline sequence must fail the drain, not be
// skipped as a replay (which would hang the run to its deadline).
func TestDrainBootstrapTurn_ErrorEventReusingLastSeqStillFails(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		msg("5", "cloning"),
		{ID: "5", Kind: provider.EventError, Text: "event stream read failed"},
	}

	_, err := orch.drainBootstrapTurn(context.Background(), &r, h.prov.sess, "5")
	require.Error(t, err)
	require.Contains(t, err.Error(), "event stream read failed")
}

func TestStreamLoop_PostRetriesThenSucceeds(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.transcriptBackoff = time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.mc.postErrs = []error{errors.New("transient post failure")}
	h.prov.sess.events = []provider.Event{msg("1", "hello"), turnEndText("2", "hello")}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	require.Equal(t, 2, h.mc.transcriptPosts(), "one failed attempt plus one success")
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "task-1:sess-1:1", posts[0].msg.IdempotencyKey)
}

func TestRun_Isolation_SlowResumeDoesNotBlockHeartbeat(t *testing.T) {
	h := newHarness(t, testConfig())
	base := axtest.New()
	base.ResumeLatency = 60 * time.Millisecond
	sub := &recAX{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.heartbeatInterval = 5 * time.Millisecond
	h.mc.heartbeatCh = make(chan struct{}, 16)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		orch.HeartbeatLoop(ctx)
	}()

	runDone := make(chan error, 1)
	go func() { runDone <- orch.HandleTask(context.Background(), repoless(issueTask())) }()

	waitForCalls(t, sub, "ResumeTask")
	for range 2 {
		select {
		case <-h.mc.heartbeatCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("heartbeat stalled while ResumeTask was in flight (ticks=%d)", h.mc.heartbeatCount())
		}
	}

	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not finish")
	}

	cancel()
	<-hbDone
	require.GreaterOrEqual(t, h.mc.heartbeatCount(), 2)
}

func waitForCalls(t *testing.T, sub *recAX, name string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(sub.callSnapshot(), name) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("ax call %q never happened; calls=%v", name, sub.callSnapshot())
}

type scriptedProvider struct {
	mu       sync.Mutex
	n        int
	sessions []provider.Session
}

func (p *scriptedProvider) Name() string { return "scripted" }

func (p *scriptedProvider) next() (provider.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n >= len(p.sessions) {
		return nil, errors.New("scripted provider: no session left")
	}
	sess := p.sessions[p.n]
	p.n++
	return sess, nil
}

func (p *scriptedProvider) Start(_ context.Context, _ provider.SessionOpts) (provider.Session, error) {
	return p.next()
}

func (p *scriptedProvider) Attach(_ context.Context, _ string) (provider.Session, error) {
	return p.next()
}

// scriptedProviderFor hands out sessions in order, one per Start or Attach.
func scriptedProviderFor(sessions ...provider.Session) func(string, string) (provider.Provider, error) {
	prov := &scriptedProvider{sessions: sessions}
	return func(string, string) (provider.Provider, error) { return prov, nil }
}

func TestClaimLoop_ConcurrencyBound(t *testing.T) {
	cfg := testConfig()
	cfg.Multica.MaxConcurrency = 1
	h := newHarness(t, cfg)
	sub := newRecAX()

	trace := newTraceLog()
	gate := make(chan struct{})
	first := &fakeSession{
		id: "sess-1", trace: trace, traceName: "first", eventsGate: gate,
		events: []provider.Event{turnEnd("1")},
	}
	second := &fakeSession{
		id: "sess-2", trace: trace, traceName: "second",
		events: []provider.Event{turnEnd("1")},
	}
	orch := h.orchestrator(sub)
	orch.providerFor = scriptedProviderFor(first, second)
	h.mc.claimQueue = []multicaclient.Task{claimTask("a"), claimTask("b")}

	done := make(chan error, 1)
	go func() { done <- orch.ClaimLoop(context.Background()) }()

	waitForTrace(t, trace, "prompt:first")
	require.Equal(t, []string{"prompt:first"}, trace.snapshot(),
		"the second run must not start while the first slot is occupied")
	close(gate)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("claim loop did not drain")
	}

	require.Equal(t,
		[]string{"prompt:first", "end:first", "prompt:second", "end:second"},
		trace.snapshot())
	require.Empty(t, h.mc.failedSnapshot(), "handler errors are reported by HandleTask's caller, not the claim loop")
}

func waitForTrace(t *testing.T, trace *traceLog, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(trace.snapshot(), want) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("trace %q never happened; trace=%v", want, trace.snapshot())
}

func TestHandleTask_StreamsAndSuspends(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()

	// The first subscription drains the clone turn; its terminal becomes the
	// task turn's baseline.
	h.prov.sess.eventScripts = [][]provider.Event{
		{turnEnd("6")},
		{msg("7", "final answer"), turnEndText("8", "final answer")},
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, "8", r.EventCursor)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.Equal(t, "final answer", r.FinalText)
	require.True(t, r.BootstrapDone)

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	require.Equal(t, expectedTaskPrompt(h.cfg, task), prompts[1])

	require.Equal(t, []string{"", "6"}, h.prov.sess.sinceIDs,
		"bootstrap drains from the session baseline; the task turn starts at its terminal")
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "task-1:sess-1:7", posts[0].msg.IdempotencyKey)

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "SuspendTask")
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))
}

func TestStreamLoop_OldTurnEndReplayDoesNotComplete(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	// A server that ignores the exclusive `after` re-delivers the previous
	// turn's terminal event first.
	r := streamingRun(t, h, task, "4")

	h.prov.sess.events = []provider.Event{
		turnEnd("4"),
		msg("5", "new answer"),
		turnEndText("6", "new answer"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	require.Equal(t, statusFinalizing, r.Status)
	require.Equal(t, "new answer", turn.FinalText)
	require.Equal(t, "6", turn.Cursor)

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1, "the old turn_end must not complete or report the turn")
	require.Equal(t, "task-1:sess-1:5", posts[0].msg.IdempotencyKey)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
	require.Equal(t, "6", got.EventCursor)
	require.Equal(t, "new answer", got.FinalText)
}

func TestStreamLoop_ChannelCloseBeforeTurnEndFails(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	// The fake's WaitIdle blocks until the probe budget expires (a busy agent
	// loop), so every close reconnects until the budget is spent.
	orch.recoveredTurnWait = 30 * time.Millisecond
	orch.attachBackoff = time.Millisecond
	orch.streamReconnect = 100 * time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{msg("1", "partial")}
	turn := &turnState{}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ended before turn completion")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NotEqual(t, statusFinalizing, got.Status)
	require.Equal(t, "1", got.EventCursor, "the reported event is durable even though the turn failed")
}

// A stream that closes while the agent loop is busy is re-opened from the
// last-seen cursor, so seen events are not replayed.
func TestStreamLoop_ReconnectsAfterCloseWhileTurnRunning(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.recoveredTurnWait = 30 * time.Millisecond
	orch.attachBackoff = time.Millisecond
	r := streamingRun(t, h, issueTask(), "")

	first := make(chan provider.Event, 1)
	first <- msg("1", "early")
	reopened := make(chan provider.Event, 2)
	reopened <- msg("2", "late answer")
	reopened <- turnEndText("3", "early\nlate answer")
	h.prov.sess.eventsCh = first
	h.prov.sess.extraCh = []<-chan provider.Event{reopened}
	turn := &turnState{}

	done := make(chan error, 1)
	go func() { done <- orch.streamLoop(context.Background(), &r, h.prov.sess, turn) }()

	require.Eventually(t, func() bool {
		return len(h.mc.transcriptSnapshot()) == 1
	}, 2*time.Second, time.Millisecond, "the first stream must be consumed before it is dropped")
	close(first)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the run must complete on the re-opened stream")
	}

	require.Equal(t, statusFinalizing, r.Status)
	require.Equal(t, "early\nlate answer", turn.FinalText)
	require.Equal(t, "3", turn.Cursor)
	require.Equal(t, 2, h.prov.sess.eventCallCount(), "exactly one reconnect after the first close")
	require.Equal(t, []string{"", "1"}, h.prov.sess.sinceIDs,
		"the re-open resumes from the last-seen cursor so seen events are not replayed")
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 2)
	require.Equal(t, "task-1:sess-1:1", posts[0].msg.IdempotencyKey)
	require.Equal(t, "task-1:sess-1:2", posts[1].msg.IdempotencyKey)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
}

// A stream that stays lost for the whole reconnect window fails the run with
// one worker-lost notice.
func TestHandleTask_ReconnectWindowExhaustedFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.attachBackoff = time.Millisecond
	orch.streamReconnect = 100 * time.Millisecond
	task := chatTask()
	h.prov.sess.eventsErrs = slices.Repeat([]error{errors.New("router: 503")}, 1000)

	start := time.Now()
	err := orch.HandleTask(context.Background(), task)
	require.ErrorIs(t, err, errStreamLost)
	require.ErrorContains(t, err, "no event stream for 100ms")
	require.ErrorContains(t, err, "router: 503")
	require.GreaterOrEqual(t, time.Since(start), orch.streamReconnect, "the whole window is spent")
	require.Greater(t, h.prov.sess.eventCallCount(), 2, "subscribe is retried inside the window")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	requireWorkerLostNotice(t, h, task)
	require.Empty(t, h.mc.completionSnapshot())
}

func requireWorkerLostNotice(t *testing.T, h *harness, task multicaclient.Task) {
	t.Helper()
	posts := h.mc.transcriptSnapshot()
	require.NotEmpty(t, posts)
	last := posts[len(posts)-1].msg
	require.Equal(t, "error", last.Type)
	require.Equal(t, workerLostNotice, last.Content)
	require.Equal(t, task.TaskID+":worker-lost", last.IdempotencyKey)
	n := 0
	for _, p := range posts {
		if p.msg.Content == workerLostNotice {
			n++
		}
	}
	require.Equal(t, 1, n, "the loss is reported once")
}

// Transient subscribe failures, as while Substrate re-places the actor, are
// retried and the run completes with its reply.
func TestHandleTask_ReconnectsAfterTransientSubscribeFailures(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.attachBackoff = time.Millisecond
	task := chatTask()
	h.prov.sess.eventsErrs = slices.Repeat([]error{errors.New("dial router: connection refused")}, 3)
	h.prov.sess.events = []provider.Event{msg("1", "the reply"), turnEndText("2", "the reply")}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Equal(t, 4, h.prov.sess.eventCallCount())
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "the reply", completions[0].output)
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1, "only the reply, no loss notice")
	require.Equal(t, "the reply", posts[0].msg.Content)
	require.Empty(t, h.mc.failedSnapshot())
}

// A cancel while the stream is being re-opened cancels the run, and the task
// token stays set until the run ends.
func TestHandleTask_CancelDuringReconnectBackoff(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.attachBackoff = time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := chatTask()
	h.prov.sess.eventsErrs = slices.Repeat([]error{errors.New("router: 503")}, 1000)

	done := make(chan error, 1)
	go func() { done <- orch.HandleTask(context.Background(), task) }()
	require.Eventually(t, func() bool { return h.prov.sess.eventCallCount() >= 3 }, 5*time.Second, time.Millisecond)
	write, ok := h.creds.lastWrite()
	require.True(t, ok)
	require.Equal(t, task.AuthToken, write.value, "the token is not cleared while the run reconnects")

	h.mc.setTaskStatus("cancelled")
	select {
	case err := <-done:
		require.ErrorIs(t, err, errRunCancelled)
	case <-time.After(5 * time.Second):
		t.Fatal("the cancel must stop the reconnecting run")
	}
	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, r.Status)
	require.Empty(t, h.mc.failedSnapshot())
	for _, p := range h.mc.transcriptSnapshot() {
		require.NotEqual(t, workerLostNotice, p.msg.Content)
	}
	write, _ = h.creds.lastWrite()
	require.Equal(t, "", write.value, "the token is cleared once the run ends")
}

// A crashed actor will not come back, so the run fails without waiting out
// the window.
func TestStreamLoop_CrashedActorFailsFast(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")
	seedTask(t, sub, h.cfg, r.ActorName)
	require.NoError(t, sub.Client.(*axtest.FakeClient).CrashTask(context.Background(), h.cfg.AX.Atespace, r.ActorName))
	closed := make(chan provider.Event)
	close(closed)
	h.prov.sess.eventsCh = closed

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{})
	require.ErrorContains(t, err, "sandbox crashed")
	require.Equal(t, 1, h.prov.sess.eventCallCount())
	requireWorkerLostNotice(t, h, task)
}

// runningTask seeds r's task in AX as running.
func runningTask(t *testing.T, h *harness, sub *recAX, r journal.Run) {
	t.Helper()
	seedTask(t, sub, h.cfg, r.ActorName)
	require.NoError(t, sub.Client.(*axtest.FakeClient).SetTaskState(context.Background(), h.cfg.AX.Atespace, r.ActorName, v1.TaskState_TASK_STATE_WORKING))
}

// A router that answers but cannot reach a running task's agent server means
// the agent server exited, so the run fails after the grace, not the window.
func TestStreamLoop_AgentServerExitedOnRunningTaskFails(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	orch.agentServerGrace = 30 * time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")
	runningTask(t, h, sub, r)
	unreachable := errors.Join(errors.New("HTTP 503: upstream connect error"), provider.ErrAgentUnreachable)
	h.prov.sess.eventsErrs = slices.Repeat([]error{unreachable}, 1000)

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{})
	require.ErrorIs(t, err, errStreamLost)
	require.ErrorIs(t, err, provider.ErrAgentUnreachable)
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, agentExitedNotice, posts[0].msg.Content)
	require.Equal(t, task.TaskID+":"+agentExitedKey, posts[0].msg.IdempotencyKey)
}

// An unreachable router, e.g. a restart or partition, gets the whole window
// even while AX reports the task running.
func TestStreamLoop_UnreachableRouterOutlastsAgentGrace(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	orch.agentServerGrace = time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")
	runningTask(t, h, sub, r)
	h.prov.sess.eventsErrs = slices.Repeat([]error{errors.New("ax: dial router: connection refused")}, 6)
	h.prov.sess.events = []provider.Event{msg("1", "reply"), turnEndText("2", "reply")}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{}))
	require.Equal(t, statusFinalizing, r.Status)
	require.Equal(t, 7, h.prov.sess.eventCallCount())
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "reply", posts[0].msg.Content)
}

// A new loss starts its own agent-server grace: an earlier loss's 503s do not
// count against it.
func TestStreamLoop_AgentGraceResetsPerLoss(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	orch.attachBackoff = time.Millisecond
	orch.agentServerGrace = 30 * time.Millisecond
	r := streamingRun(t, h, issueTask(), "")
	runningTask(t, h, sub, r)
	unreachable := errors.Join(errors.New("HTTP 503"), provider.ErrAgentUnreachable)
	h.prov.sess.eventsErrs = []error{unreachable, unreachable, nil, unreachable}
	first, last := make(chan provider.Event), make(chan provider.Event)
	h.prov.sess.extraCh = []<-chan provider.Event{first}
	h.prov.sess.eventsCh = last
	go func() {
		first <- msg("1", "progress")
		time.Sleep(3 * orch.agentServerGrace)
		close(first)
		last <- turnEnd("2")
		close(last)
	}()

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{}))
	require.Equal(t, statusFinalizing, r.Status)
	require.Equal(t, 5, h.prov.sess.eventCallCount())
}

// An agent server that no longer has the session cannot finish the turn.
func TestStreamLoop_SessionGoneFailsFast(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")
	h.prov.sess.eventsErrs = []error{provider.ErrSessionGone}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{})
	require.ErrorIs(t, err, provider.ErrSessionGone)
	requireWorkerLostNotice(t, h, task)
}

// A cursor past the session's end (the agent server lost events) restarts the
// stream at the session's current end instead of failing the run.
func TestStreamLoop_CursorAheadResetsToSessionEnd(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "9")
	h.prov.sess.eventsErrs = []error{provider.ErrCursorAhead}
	h.prov.sess.latestID = "4"
	h.prov.sess.eventScripts = [][]provider.Event{nil, {msg("5", "after reset"), turnEndText("6", "after reset")}}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{}))
	require.Equal(t, []string{"9", "4"}, h.prov.sess.sinceIDs)
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "task-1:sess-1:5", posts[0].msg.IdempotencyKey)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "6", got.EventCursor)
}

// Progress closes a loss: a stream that delivers an event before every close
// is re-opened past the reconnect window.
func TestStreamLoop_EventResetsReconnectWindow(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.recoveredTurnWait = time.Millisecond
	orch.attachBackoff = time.Millisecond
	orch.streamReconnect = 60 * time.Millisecond
	r := streamingRun(t, h, issueTask(), "")

	var streams []chan provider.Event
	for range 8 {
		streams = append(streams, make(chan provider.Event))
	}
	h.prov.sess.eventsCh = streams[0]
	for _, ch := range streams[1:] {
		h.prov.sess.extraCh = append(h.prov.sess.extraCh, ch)
	}
	go func() {
		for i, ch := range streams {
			time.Sleep(20 * time.Millisecond)
			if i == len(streams)-1 {
				ch <- turnEnd("99")
			} else {
				ch <- msg(strconv.Itoa(i+1), "b")
			}
			close(ch)
		}
	}()

	start := time.Now()
	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{}))
	require.Equal(t, statusFinalizing, r.Status)
	require.Greater(t, time.Since(start), orch.streamReconnect, "the run outlived one window")
}

func TestStreamLoop_TranscriptRetryExhaustionKeepsCursor(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.transcriptAttempts = 3
	orch.transcriptBackoff = time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "1")

	h.mc.postErrs = []error{
		errors.New("post failed 1"),
		errors.New("post failed 2"),
		errors.New("post failed 3"),
	}
	h.prov.sess.events = []provider.Event{msg("2", "never reported")}
	turn := &turnState{}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "post failed 3")
	require.Equal(t, 3, h.mc.transcriptPosts(), "the full retry budget is used")
	require.Empty(t, h.mc.transcriptSnapshot())

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "1", got.EventCursor,
		"the durable cursor must not advance past an unreported event")
	require.NotEqual(t, statusFinalizing, got.Status)
}

// Kinds the bridge does not render, such as OpenCode's permission asks, are
// skipped.
func TestStreamLoop_PermissionEventSkipsTranscript(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		{ID: "2", Kind: "permission", Text: "allow?"},
		turnEnd("3"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Empty(t, h.mc.transcriptSnapshot(), "permissions are not reported as transcripts")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
	require.Equal(t, "3", got.EventCursor)
}

func TestStreamLoop_TurnEndPersistsFinalizingOutcome(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		msg("1", "first line"),
		msg("2", "second line"),
		turnEndText("3", "first line\nsecond line"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
	require.Equal(t, "3", got.EventCursor)
	require.Equal(t, "first line\nsecond line", got.FinalText)
}

func TestHandleTask_BootstrapInterruptedCancelsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask()

	h.prov.sess.eventScripts = [][]provider.Event{{
		{ID: "1", Kind: provider.EventError, Text: "shutdown", Cancelled: true},
	}}
	h.mc.setTaskStatus("cancelled")

	err := orch.HandleTask(context.Background(), task)
	require.ErrorIs(t, err, errRunCancelled)
	require.True(t, isRemoteTermination(err))
	require.Empty(t, h.mc.failedSnapshot(), "an interrupted bootstrap is never reported as failed")
	require.Len(t, h.mc.cancelAckSnapshot(), 1)

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, r.Status)
	require.False(t, r.BootstrapDone)
}

func TestHandleTask_BootstrapDrainFailureFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()

	h.prov.sess.eventScripts = [][]provider.Event{{msg("1", "cloning")}}

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "bootstrap turn ended before completion")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	require.False(t, r.BootstrapDone)

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1, "the task turn must not be sent after a failed bootstrap")
	require.Contains(t, prompts[0], "git clone")
	require.Empty(t, h.mc.transcriptSnapshot(), "bootstrap events are never transcribed")
}

// No prompt may be sent without an event baseline, whether the failing query
// is the bootstrap's or the task turn's.
func TestHandleTask_LatestEventIDFailureFailsRun(t *testing.T) {
	for name, task := range map[string]multicaclient.Task{
		"bootstrap baseline": issueTask(),
		"task baseline":      repoless(issueTask()),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			orch := h.orchestrator(newRecAX())
			h.prov.sess.latestErr = errors.New("log unavailable")

			err := orch.HandleTask(context.Background(), task)
			require.ErrorContains(t, err, "baseline")
			require.Zero(t, h.prov.sess.promptCount())

			r, err := h.store.Run(context.Background(), task.RunID)
			require.NoError(t, err)
			require.Equal(t, statusFailed, r.Status)
		})
	}
}

// The stream starts at the session's current end, whether the prior run used
// the same provider session or not.
func TestHandleTask_PriorCursorSeeding(t *testing.T) {
	for _, tc := range []struct {
		name         string
		priorSession string
		latestID     string
		wantSince    string
		wantCursor   string
	}{
		{name: "same session", priorSession: "sess-1", latestID: "42", wantSince: "42", wantCursor: "43"},
		{name: "new session", priorSession: "sess-old", latestID: "7", wantSince: "7", wantCursor: "8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			task := issueTask()
			fp, _, _ := h.runFingerprintFor(t, orch, "default", task)

			priorTask := task
			priorTask.RunID = "run-prior"
			priorTask.TaskID = "task-prior"
			prior := seedRun(t, h, priorTask, fp, tc.priorSession)
			updateRun(t, h, prior.ID, func(rr *journal.Run) error {
				rr.EventCursor = "42"
				return nil
			})
			seedTask(t, sub, h.cfg, taskName(task))
			task.PriorSessionID = tc.priorSession

			// The fake attach always returns session "sess-1".
			h.prov.sess.latestID = tc.latestID
			h.prov.sess.events = []provider.Event{turnEnd(tc.wantCursor)}

			require.NoError(t, orch.HandleTask(context.Background(), task))
			require.Equal(t, []string{tc.wantSince}, h.prov.sess.sinceIDs)

			r, err := h.store.Run(context.Background(), task.RunID)
			require.NoError(t, err)
			require.Equal(t, tc.wantCursor, r.EventCursor)
		})
	}
}

func TestClaimLoop_CanceledWhileWaitingReleasesClaim(t *testing.T) {
	cfg := testConfig()
	cfg.Multica.MaxConcurrency = 1
	h := newHarness(t, cfg)

	gate := make(chan struct{})
	first := &fakeSession{
		id: "sess-1", eventsGate: gate,
		events: []provider.Event{turnEnd("1")},
	}
	orch := h.orchestrator(newRecAX())
	orch.providerFor = scriptedProviderFor(first)

	h.mc.claimQueue = []multicaclient.Task{claimTask("a"), claimTask("b")}
	h.mc.claimCh = make(chan struct{}, len(h.mc.claimQueue))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- orch.ClaimLoop(ctx) }()

	// Both claims are acknowledged; the second handler blocks on the semaphore.
	<-h.mc.claimCh
	<-h.mc.claimCh
	cancel()

	require.Eventually(t, func() bool {
		h.mc.mu.Lock()
		defer h.mc.mu.Unlock()
		return len(h.mc.canceled) == 1
	}, 2*time.Second, time.Millisecond, "the queued claim must be released on shutdown")

	close(gate)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("claim loop did not drain after cancellation")
	}
}

// canceledClaimClient hands the handler an already-cancelled claim context so
// both ClaimLoop select arms are ready at once, deterministically.
type canceledClaimClient struct {
	multicaclient.Client
	task multicaclient.Task
}

func (c *canceledClaimClient) ClaimLoop(ctx context.Context, handle func(context.Context, multicaclient.Task) error) error {
	hctx, cancel := context.WithCancel(ctx)
	cancel()
	return handle(hctx, c.task)
}

// Shutdown with a free slot must not start a task: the claim is released just
// like one blocked on the semaphore.
func TestClaimLoop_CanceledWithFreeSlotDoesNotStartTask(t *testing.T) {
	h := newHarness(t, testConfig())
	task := claimTask("a")
	orch := h.orchestrator(newRecAX())
	orch.multica = &canceledClaimClient{Client: h.mc, task: task}

	done := make(chan error, 1)
	go func() { done <- orch.ClaimLoop(context.Background()) }()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("claim loop did not drain after cancellation")
	}

	require.Len(t, h.mc.cancelAckSnapshot(), 1, "the free-slot claim must still be released on shutdown")
	require.Empty(t, h.mc.failedSnapshot(), "a successful CancelAck never falls back to FailTask")

	start, attach := h.prov.counts()
	require.Zero(t, start)
	require.Zero(t, attach, "no run may start on a cancelled claim context")
	_, err := h.store.Run(context.Background(), task.RunID)
	require.Error(t, err, "the task must not be journaled when shutdown wins")
}

// failUsageStore fails every UpdateRun that adds usage.
type failUsageStore struct {
	journal.Store
}

func (s *failUsageStore) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	return s.Store.UpdateRun(ctx, id, func(r *journal.Run) error {
		before := len(r.Usage)
		if err := fn(r); err != nil {
			return err
		}
		if len(r.Usage) != before {
			return errors.New("journal: simulated usage write failure")
		}
		return nil
	})
}

// A failed usage write leaves an error event's outcome unchanged.
func TestStreamLoop_ErrorUsageWriteFailureKeepsOutcome(t *testing.T) {
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 7}}
	t.Run("error", func(t *testing.T) {
		h := newHarness(t, testConfig())
		orch := h.orchestrator(newRecAX())
		orch.store = &failUsageStore{Store: h.store}
		r := streamingRun(t, h, issueTask(), "")
		h.prov.sess.events = []provider.Event{{ID: "1", Kind: provider.EventError, Text: "model exploded", Usage: usage}}

		err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
		require.ErrorContains(t, err, "provider error")
		require.ErrorContains(t, err, "model exploded")
		require.NotContains(t, err.Error(), "journal usage")
	})
	t.Run("cancelled", func(t *testing.T) {
		h := newHarness(t, testConfig())
		orch := h.orchestrator(newRecAX())
		orch.store = &failUsageStore{Store: h.store}
		r := streamingRun(t, h, issueTask(), "")
		h.mc.setTaskStatus("cancelled")
		h.prov.sess.events = []provider.Event{{ID: "1", Kind: provider.EventError, Text: "user", Cancelled: true, Usage: usage}}

		err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
		require.ErrorIs(t, err, errRunCancelled)
		require.Len(t, h.mc.cancelAckSnapshot(), 1)
		got, err := h.store.Run(context.Background(), r.ID)
		require.NoError(t, err)
		require.Equal(t, statusCancelled, got.Status)
	})
}

// A turn_end without text, as an older agent server sends it, takes the
// answer from session history; a failed history read keeps the empty text.
func TestStreamLoop_EmptyTurnEndTextFallsBackToHistory(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	r := streamingRun(t, h, issueTask(), "")
	h.prov.sess.events = []provider.Event{msg("1", "the answer"), turnEnd("2")}
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
		{ID: "msg_a1", Role: "assistant", Text: "the answer"},
	}

	turn := &turnState{Cursor: r.EventCursor}
	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Equal(t, "the answer", turn.FinalText)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "the answer", got.FinalText)

	r = streamingRun(t, h, claimTask("2"), "")
	h.prov.sess.historyErr = errors.New("history unavailable")
	turn = &turnState{Cursor: r.EventCursor}
	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Empty(t, turn.FinalText)
	got, err = h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
	require.Empty(t, got.FinalText)
}
