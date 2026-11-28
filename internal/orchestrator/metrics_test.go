package orchestrator

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// recMetrics records every Metrics call; it is safe for concurrent use.
type recMetrics struct {
	mu       sync.Mutex
	runs     map[string]int
	inFlight int
	claims   int
	resumes  int
	lag      []float64
	failures int
	recon    map[string]int
}

func newRecMetrics() *recMetrics {
	return &recMetrics{runs: map[string]int{}, recon: map[string]int{}}
}

func (m *recMetrics) locked(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn()
}

func (m *recMetrics) IncRunState(state string)    { m.locked(func() { m.runs[state]++ }) }
func (m *recMetrics) IncRunsInFlight(delta int)   { m.locked(func() { m.inFlight += delta }) }
func (m *recMetrics) ObserveClaimToActor(float64) { m.locked(func() { m.claims++ }) }
func (m *recMetrics) ObserveActorResume(float64)  { m.locked(func() { m.resumes++ }) }
func (m *recMetrics) ObserveSSEEventLag(s float64) {
	m.locked(func() { m.lag = append(m.lag, s) })
}
func (m *recMetrics) IncTranscriptPostFailure() { m.locked(func() { m.failures++ }) }
func (m *recMetrics) IncReconcile(result string) {
	m.locked(func() { m.recon[result]++ })
}

func (m *recMetrics) runStates() (out map[string]int) {
	m.locked(func() { out = maps.Clone(m.runs) })
	return out
}

// withMetrics installs a recording sink on orch.
func withMetrics(orch *Orchestrator) *recMetrics {
	m := newRecMetrics()
	orch.metrics = m
	return m
}

// chatRun is a repo-less chat claim, so HandleTask skips the bootstrap.
func chatRun() multicaclient.Task {
	task := repoless(issueTask())
	task.Kind = "chat"
	task.ChatSessionID = "chat-1"
	return task
}

func TestMetrics_RunStates(t *testing.T) {
	t.Run("done", func(t *testing.T) {
		h := newHarness(t, testConfig())
		orch := h.orchestrator(newRecAX())
		m := withMetrics(orch)
		require.NoError(t, orch.HandleTask(context.Background(), issueTask()))
		require.Equal(t, map[string]int{"done": 1}, m.runStates())
		require.Equal(t, 1, m.claims)
	})

	t.Run("failed", func(t *testing.T) {
		h := newHarness(t, testConfig())
		h.prov.startErr = errors.New("provider unavailable")
		orch := h.orchestrator(newRecAX())
		m := withMetrics(orch)
		require.Error(t, orch.HandleTask(context.Background(), issueTask()))
		require.Equal(t, map[string]int{"failed": 1}, m.runStates())
	})

	t.Run("cancelled once", func(t *testing.T) {
		h, orch, _, r := streamingHarness(t)
		m := withMetrics(orch)
		h.mc.setTaskStatus("cancelled")
		for range 2 {
			err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
			require.ErrorIs(t, err, errRunCancelled)
		}
		require.Equal(t, map[string]int{"cancelled": 1}, m.runStates())
	})
}

func TestMetrics_RunsInFlightReturnsToZero(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	m := withMetrics(orch)
	h.mc.claimQueue = []multicaclient.Task{chatRun()}
	h.prov.sess.events = []agentapi.Event{turnEnd("1")}

	require.NoError(t, orch.ClaimLoop(context.Background()))
	require.Equal(t, map[string]int{"done": 1}, m.runStates())
	require.Zero(t, m.inFlight)
}

func TestMetrics_TranscriptFailureCountedOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	m := withMetrics(orch)
	orch.transcriptBackoff = time.Millisecond
	h.mc.postErrs = slices.Repeat([]error{errors.New("boom")}, 6)
	h.prov.sess.events = []agentapi.Event{msg("1", "hi")}

	require.Error(t, orch.HandleTask(context.Background(), chatRun()))
	require.Equal(t, 1, m.failures)
}

func TestMetrics_ActorResumeObserved(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	m := withMetrics(orch)
	first := chatRun()
	require.NoError(t, orch.HandleTask(context.Background(), first))

	second := first
	second.TaskID = "run-2"
	second.TaskID = "task-2"
	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.Equal(t, 2, m.resumes, "the create-resume and the follow-up resume are each observed once")
}

func TestMetrics_ReconcileResults(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	m := withMetrics(orch)

	// A run that never started fails reconciliation.
	failedTask := issueTask()
	failedTask.TaskID = "run-failed"
	failedTask.TaskID = "task-failed"
	failedTask.IssueID = "issue-failed"
	seedRun(t, h, failedTask, "fp", "")

	// A streaming run resumes and finalizes.
	okTask := repoless(issueTask())
	okTask.TaskID = "run-ok"
	okTask.TaskID = "task-ok"
	okTask.IssueID = "issue-ok"
	r := seedRun(t, h, okTask, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "5"
		return nil
	})
	seedTask(t, sub, h.cfg, r.ActorName)
	h.prov.sess.events = []agentapi.Event{turnEnd("6")}

	require.Error(t, reconcileAll(context.Background(), orch))
	require.Equal(t, map[string]int{"ok": 1, "error": 1}, m.recon)
}

func TestMetrics_ReconciledFinalizingDoneCountedOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	m := withMetrics(orch)

	task := chatRun()
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID:          task.TaskID,
		Kind:        task.Kind,
		WorkspaceID: task.WorkspaceID,
		AgentID:     task.AgentID,
		Profile:     "default",
		Deadline:    time.Now().UTC().Add(time.Hour),
		Status:      statusFinalizing,
	}))

	require.NoError(t, reconcileAll(context.Background(), orch))
	require.Equal(t, map[string]int{"done": 1}, m.runStates())

	got, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
}

func TestMetrics_SSELagObserved(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	m := withMetrics(orch)
	h.prov.sess.events = []agentapi.Event{
		{ID: "1", Kind: agentapi.EventMessagePart, Text: "hi", Time: time.Now().Add(-5 * time.Second)},
		turnEnd("2"),
	}

	require.NoError(t, orch.HandleTask(context.Background(), chatRun()))
	require.Len(t, m.lag, 1, "only timestamped events are observed")
	require.GreaterOrEqual(t, m.lag[0], 4.0)
	require.Less(t, m.lag[0], 60.0)
}

func TestReloadConfig_SwapsProfilesAndBindings(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())

	_, _, profile, live, err := orch.resolveProfile("rt-test")
	require.NoError(t, err)
	require.Equal(t, "ep-a/model-a", profile.DefaultModel)
	require.Empty(t, live.Bindings["agent-1"].Credentials)

	next := testConfig()
	next.Endpoints["ep-b"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat}
	next.Profiles = map[string]config.Profile{"default": {ModelEndpoints: []string{"ep-b"}, DefaultModel: "ep-b/model-b"}}
	creds := []config.HostCredential{{Host: "api.example.com"}}
	next.Bindings = map[string]config.Binding{"agent-1": {Credentials: creds}}
	require.NoError(t, orch.ReloadConfig(next))

	_, _, profile, live, err = orch.resolveProfile("rt-test")
	require.NoError(t, err)
	require.Equal(t, "ep-b/model-b", profile.DefaultModel)
	require.Contains(t, live.Endpoints, "ep-b", "endpoints reload with the profiles")
	require.Equal(t, creds, live.Bindings["agent-1"].Credentials)
}

// Only the race detector can fail this test.
func TestReloadConfig_RaceFreeConcurrentReaders(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())

	next := testConfig()
	next.Profiles = map[string]config.Profile{"default": {ModelEndpoints: []string{"ep-a"}, DefaultModel: "ep-a/model-b"}}

	require.NoError(t, orch.ReloadConfig(next))
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 200 {
			_ = orch.ReloadConfig(next)
		}
	})
	// require is not goroutine-safe: collect failures for the test goroutine.
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			for range 200 {
				name, _, p, _, err := orch.resolveProfile("rt-test")
				if err != nil {
					errs <- err
					return
				}
				if name != "default" || p.DefaultModel == "" {
					errs <- errors.New("resolveProfile returned the wrong live config")
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

// Shutdown stops new claims but lets the in-flight run finish.
func TestClaimLoop_ShutdownDrainsInFlightRun(t *testing.T) {
	h := newHarness(t, testConfig())
	h.cfg.AX.RunDeadline = 10 * time.Second
	orch := h.orchestrator(newRecAX())

	task := chatRun()
	h.mc.claimQueue = []multicaclient.Task{task}

	started := make(chan struct{})
	var once sync.Once
	h.prov.sess.onSend = func(string) { once.Do(func() { close(started) }) }
	gate := make(chan struct{})
	h.prov.sess.eventsGate = gate
	h.prov.sess.events = []agentapi.Event{turnEnd("2")}

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan error, 1)
	go func() { loopDone <- orch.ClaimLoop(ctx) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("run never started")
	}

	cancel()
	close(gate)

	select {
	case err := <-loopDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("claim loop did not drain the in-flight run")
	}

	got, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Empty(t, h.mc.failedSnapshot())
}

func TestHeartbeatLoop_RecordsLastHeartbeatImmediately(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	require.True(t, orch.LastHeartbeat().IsZero())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		orch.HeartbeatLoop(ctx)
	}()

	require.Eventually(t, func() bool {
		return !orch.LastHeartbeat().IsZero()
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, 1, h.mc.heartbeatCount(), "heartbeat is sent on entry, before the first tick")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat loop did not stop")
	}
}
