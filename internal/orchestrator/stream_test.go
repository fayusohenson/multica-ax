package orchestrator

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate/substratetest"
)

// Seeds a streaming run at the given cursor; returns the durable copy.
func streamingRun(t *testing.T, h *harness, task multicaclient.Task, cursor string) journal.Run {
	t.Helper()
	r := seedRun(t, h, task, "fp", "")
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

func TestStreamLoop_PostsTranscriptsInOrder(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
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
	require.Equal(t, []string{"task-1:1", "task-1:2", "task-1:3", "task-1:4"}, []string{
		posts[0].msg.IdempotencyKey, posts[1].msg.IdempotencyKey, posts[2].msg.IdempotencyKey, posts[3].msg.IdempotencyKey,
	})
	require.Equal(t, []string{"text", "thinking", "tool_use", "tool_result"}, []string{
		posts[0].msg.Type, posts[1].msg.Type, posts[2].msg.Type, posts[3].msg.Type,
	})
	// Text joins the final answer; thinking does not. Tool messages carry the
	// structured shape Multica's own daemon posts: name, call id, input on
	// tool_use and the result on tool_result's Output.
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
	require.Equal(t, "first", turn.FinalText)
	require.True(t, turn.SawTurnEnd)
	require.False(t, turn.SawError)
	require.Equal(t, "5", turn.Cursor)
}

func TestStreamLoop_CompletionRequiresTurnEnd(t *testing.T) {
	// Phase 1 (R19): message_part without turn_end never completes; cancel directly to avoid racing a timer.
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	r := streamingRun(t, h, task, "")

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
	require.False(t, turn.SawTurnEnd, "a message_part alone must not complete a turn")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NotEqual(t, statusFinalizing, got.Status, "a message_part alone must not complete a run")
	require.Equal(t, "1", got.EventCursor, "the successfully reported event stays durable")

	// Phase 2: the terminal turn_end completes and finalizes.
	cfg2 := testConfig()
	h2 := newHarness(t, cfg2)
	orch2 := h2.orchestrator(newRecSubstrate())
	task2 := issueTask()
	task2.RepoURL = ""
	task2.Branch = ""
	h2.prov.sess.events = []provider.Event{
		msg("1", "final answer"),
		turnEnd("2"),
	}

	require.NoError(t, orch2.HandleTask(context.Background(), task2))
	r2, err := h2.store.Run(context.Background(), task2.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r2.Status)
	require.Equal(t, "2", r2.EventCursor)
}

func TestStreamLoop_DoesNotDuplicateAfterReplay(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	r := streamingRun(t, h, task, "2")

	// The stream re-delivers the already-seen prefix after a restart.
	h.prov.sess.events = []provider.Event{
		msg("1", "one"),
		msg("2", "two"),
		msg("3", "three"),
		msg("4", "four"),
		turnEnd("5"),
	}
	turn := &turnState{Cursor: r.EventCursor}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 2, "events at or below the durable cursor must be skipped")
	require.Equal(t, "task-1:3", posts[0].msg.IdempotencyKey)
	require.Equal(t, "task-1:4", posts[1].msg.IdempotencyKey)
	require.Equal(t, "three\nfour", turn.FinalText)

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
	orch := New(Deps{
		Store:       counting,
		Multica:     h.mc,
		Substrate:   substratetest.New(),
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
	// Generous interval makes batching deterministic without sleeps.
	orch.cursorFlushInterval = time.Second

	r := journal.Run{
		ID: "run-1", TaskID: "task-1", Kind: "issue", Profile: "default",
		Payload: []byte(`{}`), Status: statusStreaming, Deadline: time.Now().Add(time.Hour),
	}
	require.NoError(t, counting.CreateRun(context.Background(), r))

	h.prov.sess.events = []provider.Event{
		msg("1", "one"), msg("2", "two"), msg("3", "three"), msg("4", "four"),
		turnEnd("5"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	got, err := counting.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "5", got.EventCursor, "the final cursor must be the last event")
	require.Less(t, counting.cursorWrites(), 5)
	require.LessOrEqual(t, counting.cursorWrites(), 2)
}

func TestStreamLoop_ErrorEventFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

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
	require.Equal(t, "task-1:2", posts[1].msg.IdempotencyKey)

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "SuspendActor")
}

func TestStreamLoop_ErrorEventReusingLastSeqStillFails(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	// Synthetic read-failure event reuses the last durable seq: acted on, cursor not re-advanced.
	h.prov.sess.events = []provider.Event{
		msg("5", "working"),
		{ID: "5", Kind: provider.EventError, Text: "event stream read failed"},
	}
	turn := &turnState{}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "event stream read failed")
	require.True(t, turn.SawError)
	require.Equal(t, "5", turn.Cursor)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, "5", got.EventCursor)
}

// The bootstrap drain applies the same replay rule as streamLoop: a synthetic
// error event reusing the baseline sequence must fail the run with the
// provider's error text, not be skipped as replay (which would hang the run
// to its deadline).
func TestDrainBootstrapTurn_ErrorEventReusingLastSeqStillFails(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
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
	orch := h.orchestrator(newRecSubstrate())
	orch.transcriptBackoff = time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.mc.postErrs = []error{errors.New("transient post failure")}
	h.prov.sess.events = []provider.Event{msg("1", "hello"), turnEnd("2")}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	require.Equal(t, 2, h.mc.transcriptPosts(), "one failed attempt plus one success")
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "task-1:1", posts[0].msg.IdempotencyKey)
}

func TestRun_Isolation_SlowResumeDoesNotBlockHeartbeat(t *testing.T) {
	cfg := testConfig()
	h := newHarness(t, cfg)
	base := substratetest.New()
	base.ResumeLatency = 60 * time.Millisecond
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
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

	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	runDone := make(chan error, 1)
	go func() { runDone <- orch.HandleTask(context.Background(), task) }()

	// Wait until ResumeActor is in flight, then prove heartbeats keep ticking.
	waitForCalls(t, sub, "ResumeActor")
	for range 2 {
		select {
		case <-h.mc.heartbeatCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("heartbeat stalled while ResumeActor was in flight (ticks=%d)", h.mc.heartbeatCount())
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

func waitForCalls(t *testing.T, sub *recSubstrate, name string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(sub.callSnapshot(), name) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("substrate call %q never happened; calls=%v", name, sub.callSnapshot())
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

func (p *scriptedProvider) Attach(_ context.Context, _ string, _ provider.SessionOpts) (provider.Session, error) {
	return p.next()
}

func TestClaimLoop_ConcurrencyBound(t *testing.T) {
	cfg := testConfig()
	cfg.Multica.MaxConcurrency = 1
	h := newHarness(t, cfg)
	sub := newRecSubstrate()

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
	prov := &scriptedProvider{sessions: []provider.Session{first, second}}

	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   sub,
		ProviderFor: func(string, string) (provider.Provider, error) { return prov, nil },
		Cfg:         cfg,
	})

	base := func(id, issue string) multicaclient.Task {
		return multicaclient.Task{
			RunID: "run-" + id, TaskID: "task-" + id, WorkspaceID: "ws-1",
			AgentID: "agent-1", Kind: "issue", IssueID: issue,
			AuthToken: "mat_supersecret",
		}
	}
	h.mc.claimQueue = []multicaclient.Task{base("a", "issue-a"), base("b", "issue-b")}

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
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()

	// Call 1 drains the bootstrap clone turn; call 2 is the task turn. The
	// bootstrap terminal ("6") becomes the baseline for the task stream, so the
	// task turn's events start at 7.
	h.prov.sess.eventScripts = [][]provider.Event{
		{turnEnd("6")},
		{msg("7", "final answer"), turnEnd("8")},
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
	require.Equal(t, "task-1:7", posts[0].msg.IdempotencyKey)

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "SuspendActor")
	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

func TestStreamLoop_OldTurnEndReplayDoesNotComplete(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	// The durable cursor is 4; a server that ignores the exclusive `after`
	// re-delivers the previous turn's terminal event first.
	r := streamingRun(t, h, task, "4")

	h.prov.sess.events = []provider.Event{
		turnEnd("4"), // stale: at the starting baseline
		msg("5", "new answer"),
		turnEnd("6"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	require.True(t, turn.SawTurnEnd)
	require.Equal(t, "new answer", turn.FinalText)
	require.Equal(t, "6", turn.Cursor)

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1, "the old turn_end must not complete or report the turn")
	require.Equal(t, "task-1:5", posts[0].msg.IdempotencyKey)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
	require.Equal(t, "6", got.EventCursor)
	require.Equal(t, "new answer", got.FinalText)
}

func TestStreamLoop_ChannelCloseBeforeTurnEndFails(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	// A stream close without a context error now probes the agent loop and
	// reconnects (bounded); shrink the probe budget and backoff so the
	// exhausted budget fails fast instead of running out the defaults.
	orch.recoveredTurnWait = 30 * time.Millisecond
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{msg("1", "partial")}
	turn := &turnState{}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ended before turn completion")
	require.False(t, turn.SawTurnEnd)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NotEqual(t, statusFinalizing, got.Status)
	require.Equal(t, "1", got.EventCursor, "the reported event is durable even though the turn failed")
}

// A stream that closes mid-turn while the agent loop is still busy must not
// fail the run: streamLoop re-opens the stream from the last-seen cursor and
// completes when the re-opened stream delivers turn_end. Already-seen events
// are not replayed (the re-subscribe cursor skips them).
func TestStreamLoop_ReconnectsAfterCloseWhileTurnRunning(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	// The fake's default WaitIdle blocks until the probe budget expires (a
	// busy agent loop); shrink the budget and the reconnect backoff.
	orch.recoveredTurnWait = 30 * time.Millisecond
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	r := streamingRun(t, h, task, "")

	first := make(chan provider.Event, 1)
	first <- msg("1", "early")
	reopened := make(chan provider.Event, 2)
	reopened <- msg("2", "late answer")
	reopened <- turnEnd("3")
	h.prov.sess.eventsCh = first
	h.prov.sess.extraCh = []<-chan provider.Event{reopened}
	turn := &turnState{}

	done := make(chan error, 1)
	go func() { done <- orch.streamLoop(context.Background(), &r, h.prov.sess, turn) }()

	// Wait until the first stream delivered its event, then drop the stream
	// (router restart) while the turn is running.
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

	require.True(t, turn.SawTurnEnd)
	require.Equal(t, "early\nlate answer", turn.FinalText)
	require.Equal(t, "3", turn.Cursor)
	require.Equal(t, 2, h.prov.sess.eventCallCount(), "exactly one reconnect after the first close")
	require.Equal(t, []string{"", "1"}, h.prov.sess.sinceIDs,
		"the re-open resumes from the last-seen cursor so seen events are not replayed")
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 2)
	require.Equal(t, "task-1:1", posts[0].msg.IdempotencyKey)
	require.Equal(t, "task-1:2", posts[1].msg.IdempotencyKey)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
}

// Reconnects are bounded: a router that keeps closing the stream while the
// agent loop stays busy fails the run after maxStreamReconnects re-opens,
// instead of spinning until the deadline.
func TestStreamLoop_ReconnectBudgetExhaustedFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.recoveredTurnWait = 20 * time.Millisecond
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	r := streamingRun(t, h, task, "")

	// Every subscribe returns a channel that closes immediately; the fake's
	// default WaitIdle blocks until the probe budget expires (busy loop).
	closed := make(chan provider.Event)
	close(closed)
	h.prov.sess.eventsCh = closed
	turn := &turnState{}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, turn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ended before turn completion")
	require.False(t, turn.SawTurnEnd)
	require.Equal(t, maxStreamReconnects+1, h.prov.sess.eventCallCount(),
		"the initial subscribe plus one per reconnect budget unit")
}

func TestStreamLoop_TranscriptRetryExhaustionKeepsCursor(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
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

func TestStreamLoop_PermissionEventSkipsTranscript(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		{ID: "2", Kind: provider.EventPermission, Text: "allow?"},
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
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	r := streamingRun(t, h, task, "")

	h.prov.sess.events = []provider.Event{
		msg("1", "first line"),
		msg("2", "second line"),
		turnEnd("3"),
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))

	// The turn_end write is the unrecoverable completion window: status,
	// terminal cursor and final text must all be durable in one record.
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
	require.Equal(t, "3", got.EventCursor)
	require.Equal(t, "first line\nsecond line", got.FinalText)
}

func TestHandleTask_BootstrapInterruptedCancelsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask()

	// Interrupted bootstrap + Multica-reported cancel = cancellation, not failure.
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
	sub := newRecSubstrate()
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

func TestHandleTask_LatestEventIDFailureFailsRun(t *testing.T) {
	t.Run("bootstrap baseline", func(t *testing.T) {
		h := newHarness(t, testConfig())
		orch := h.orchestrator(newRecSubstrate())
		task := issueTask()
		h.prov.sess.latestErr = errors.New("log unavailable")

		err := orch.HandleTask(context.Background(), task)
		require.Error(t, err)
		require.Contains(t, err.Error(), "baseline")
		require.Zero(t, h.prov.sess.promptCount(), "no prompt may be sent without a baseline")

		r, err := h.store.Run(context.Background(), task.RunID)
		require.NoError(t, err)
		require.Equal(t, statusFailed, r.Status)
	})

	t.Run("task baseline", func(t *testing.T) {
		h := newHarness(t, testConfig())
		orch := h.orchestrator(newRecSubstrate())
		task := issueTask()
		task.RepoURL = "" // no bootstrap; the pre-prompt baseline is the first query
		task.Branch = ""
		h.prov.sess.latestErr = errors.New("log unavailable")

		err := orch.HandleTask(context.Background(), task)
		require.Error(t, err)
		require.Contains(t, err.Error(), "baseline")
		require.Zero(t, h.prov.sess.promptCount())

		r, err := h.store.Run(context.Background(), task.RunID)
		require.NoError(t, err)
		require.Equal(t, statusFailed, r.Status)
	})
}

func TestHandleTask_SeedsPriorCursorForSameSession(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	priorTask := task
	priorTask.RunID = "run-prior"
	priorTask.TaskID = "task-prior"
	prior := seedRun(t, h, priorTask, fp, "sess-1")
	require.NoError(t, h.store.UpdateRun(context.Background(), prior.ID, func(rr *journal.Run) error {
		rr.EventCursor = "42"
		return nil
	}))
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))

	// The fake attach returns the same stable session ID, so the prior cursor
	// is a valid starting point.
	h.prov.sess.events = []provider.Event{turnEnd("43")}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Equal(t, []string{"42"}, h.prov.sess.sinceIDs,
		"a same-session resume seeds the prior cursor")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, "43", r.EventCursor)
}

func TestHandleTask_DoesNotSeedCursorForNewSession(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	priorTask := task
	priorTask.RunID = "run-prior"
	priorTask.TaskID = "task-prior"
	prior := seedRun(t, h, priorTask, fp, "sess-old")
	require.NoError(t, h.store.UpdateRun(context.Background(), prior.ID, func(rr *journal.Run) error {
		rr.EventCursor = "42"
		return nil
	}))
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))

	// Different session: sequence numbering restarted; the old cursor must not be copied.
	h.prov.sess.latestID = "7"
	h.prov.sess.events = []provider.Event{turnEnd("8")}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Equal(t, []string{"7"}, h.prov.sess.sinceIDs,
		"a new provider session starts from the current end, not the old cursor")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, "8", r.EventCursor)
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
	prov := &scriptedProvider{sessions: []provider.Session{first}}
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   newRecSubstrate(),
		ProviderFor: func(string, string) (provider.Provider, error) { return prov, nil },
		Cfg:         cfg,
	})

	h.mc.claimQueue = []multicaclient.Task{
		{RunID: "run-a", TaskID: "task-a", WorkspaceID: "ws-1", AgentID: "agent-1", Kind: "issue", IssueID: "issue-a", AuthToken: "mat_supersecret"},
		{RunID: "run-b", TaskID: "task-b", WorkspaceID: "ws-1", AgentID: "agent-1", Kind: "issue", IssueID: "issue-b", AuthToken: "mat_supersecret"},
	}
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

// canceledClaimClient hands the handler an already-cancelled claim context:
// both ClaimLoop select arms (Done and the free semaphore slot) are ready at
// once, making the shutdown race deterministic instead of a 50/50 select.
type canceledClaimClient struct {
	multicaclient.Client
	task multicaclient.Task
}

func (c *canceledClaimClient) ClaimLoop(ctx context.Context, handle func(context.Context, multicaclient.Task) error) error {
	hctx, cancel := context.WithCancel(ctx)
	cancel()
	return handle(hctx, c.task)
}

// Shutdown with a free semaphore slot must not start a task: the acquired
// slot is re-checked against the cancelled claim context and the claim is
// released exactly like the blocked-on-slot case.
func TestClaimLoop_CanceledWithFreeSlotDoesNotStartTask(t *testing.T) {
	cfg := testConfig()
	cfg.Multica.MaxConcurrency = 3
	h := newHarness(t, cfg)
	sub := newRecSubstrate()

	task := multicaclient.Task{
		RunID: "run-a", TaskID: "task-a", WorkspaceID: "ws-1",
		AgentID: "agent-1", Kind: "issue", IssueID: "issue-a",
		AuthToken: "mat_supersecret",
	}
	prov := &fakeProvider{sess: &fakeSession{id: "sess-1"}}
	orch := New(Deps{
		Store:       h.store,
		Multica:     &canceledClaimClient{Client: h.mc, task: task},
		Substrate:   sub,
		ProviderFor: func(string, string) (provider.Provider, error) { return prov, nil },
		Cfg:         cfg,
	})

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

	start, attach := prov.counts()
	require.Zero(t, start)
	require.Zero(t, attach, "no run may start on a cancelled claim context")
	_, err := h.store.Run(context.Background(), task.RunID)
	require.Error(t, err, "the task must not be journaled when shutdown wins")
}
