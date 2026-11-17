package orchestrator

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// recMetrics is a thread-safe recording implementation of the Metrics
// interface. Tests assert on snapshots, never on wall-clock precision.
type recMetrics struct {
	mu       sync.Mutex
	runs     map[string]int
	inFlight int
	claims   []float64
	resumes  []float64
	lag      []float64
	failures int
	recon    map[string]int
}

func newRecMetrics() *recMetrics {
	return &recMetrics{runs: map[string]int{}, recon: map[string]int{}}
}

func (m *recMetrics) IncRunState(state string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs[state]++
}

func (m *recMetrics) IncRunsInFlight(delta int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inFlight += delta
}

func (m *recMetrics) ObserveClaimToActor(seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.claims = append(m.claims, seconds)
}

func (m *recMetrics) ObserveActorResume(seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.resumes = append(m.resumes, seconds)
}

func (m *recMetrics) ObserveSSEEventLag(seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lag = append(m.lag, seconds)
}

func (m *recMetrics) IncTranscriptPostFailure() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures++
}

func (m *recMetrics) IncReconcile(result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recon[result]++
}

func (m *recMetrics) runStates() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := maps.Clone(m.runs)
	return out
}

func (m *recMetrics) reconcileCounts() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := maps.Clone(m.recon)
	return out
}

func (m *recMetrics) sseLags() []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]float64(nil), m.lag...)
}

func (m *recMetrics) claimCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.claims)
}

func (m *recMetrics) transcriptFailures() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.failures
}

func TestMetrics_RunStates(t *testing.T) {
	t.Run("done", func(t *testing.T) {
		h := newHarness(t, testConfig())
		m := newRecMetrics()
		orch := New(Deps{
			Store:       h.store,
			Multica:     h.mc,
			Substrate:   newRecSubstrate(),
			Credentials: h.creds,
			ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
			Cfg:         h.cfg,
			Metrics:     m,
		})
		require.NoError(t, orch.HandleTask(context.Background(), issueTask()))
		require.Equal(t, map[string]int{"done": 1}, m.runStates())
		m.mu.Lock()
		require.Equal(t, 0, m.inFlight, "in-flight gauge must return to zero")
		m.mu.Unlock()
	})

	t.Run("failed", func(t *testing.T) {
		h := newHarness(t, testConfig())
		h.prov.startErr = errors.New("provider unavailable")
		m := newRecMetrics()
		orch := New(Deps{
			Store:       h.store,
			Multica:     h.mc,
			Substrate:   newRecSubstrate(),
			Credentials: h.creds,
			ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
			Cfg:         h.cfg,
			Metrics:     m,
		})
		require.Error(t, orch.HandleTask(context.Background(), issueTask()))
		require.Equal(t, map[string]int{"failed": 1}, m.runStates())
	})

	t.Run("cancelled once", func(t *testing.T) {
		h := newHarness(t, testConfig())
		sub := newRecSubstrate()
		m := newRecMetrics()
		orch := New(Deps{
			Store:       h.store,
			Multica:     h.mc,
			Substrate:   sub,
			Credentials: h.creds,
			ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
			Cfg:         h.cfg,
			Metrics:     m,
		})
		task := issueTask()
		task.RepoURL = ""
		task.Branch = ""
		r := seedRun(t, h, task, "fp", "sess-1")
		r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
			rr.Status = statusStreaming
			rr.EventCursor = "1"
			return nil
		})
		require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
		h.prov.sess.events = []provider.Event{turnEnd("2")}

		require.NoError(t, orch.cancelRun(context.Background(), r.ID))
		require.NoError(t, orch.cancelRun(context.Background(), r.ID))
		require.Equal(t, map[string]int{"cancelled": 1}, m.runStates())
	})
}

func TestMetrics_ClaimToActorObserved(t *testing.T) {
	h := newHarness(t, testConfig())
	m := newRecMetrics()
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   newRecSubstrate(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
		Metrics:     m,
	})
	require.NoError(t, orch.HandleTask(context.Background(), issueTask()))
	require.Equal(t, 1, m.claimCount())
}

func TestMetrics_TranscriptFailureCountedOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	m := newRecMetrics()
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   newRecSubstrate(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
		Metrics:     m,
	})
	orch.transcriptBackoff = time.Millisecond
	h.mc.postErrs = []error{
		errors.New("boom"), errors.New("boom"), errors.New("boom"),
		errors.New("boom"), errors.New("boom"), errors.New("boom"),
	}
	task := issueTask()
	task.Kind = "chat"
	task.ChatSessionID = "chat-1"
	task.RepoURL = ""
	task.Branch = ""
	h.prov.sess.events = []provider.Event{{ID: "1", Kind: provider.EventMessagePart, Text: "hi"}}

	require.Error(t, orch.HandleTask(context.Background(), task))
	require.Equal(t, 1, m.transcriptFailures())
}

func TestMetrics_ActorResumeObserved(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	m := newRecMetrics()
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   sub,
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
		Metrics:     m,
	})
	first := issueTask()
	first.Kind = "chat"
	first.ChatSessionID = "chat-1"
	first.RepoURL = ""
	first.Branch = ""
	require.NoError(t, orch.HandleTask(context.Background(), first))

	second := first
	second.RunID = "run-2"
	second.TaskID = "task-2"
	require.NoError(t, orch.HandleTask(context.Background(), second))

	m.mu.Lock()
	resumes := len(m.resumes)
	m.mu.Unlock()
	// Fresh create-resume plus the second run's resume: both observed.
	require.Equal(t, 2, resumes, "each actor resume is observed exactly once")
}

func TestMetrics_ReconcileResults(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	m := newRecMetrics()
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   sub,
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
		Metrics:     m,
	})

	// A run that never started fails during reconciliation.
	failedTask := issueTask()
	failedTask.RunID = "run-failed"
	failedTask.TaskID = "task-failed"
	failedTask.IssueID = "issue-failed"
	seedRun(t, h, failedTask, "fp", "")

	// A streaming run resumes with no remaining events and finalizes.
	okTask := issueTask()
	okTask.RunID = "run-ok"
	okTask.TaskID = "task-ok"
	okTask.IssueID = "issue-ok"
	okTask.RepoURL = ""
	okTask.Branch = ""
	r := seedRun(t, h, okTask, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "5"
		rr.Payload = sanitizedPayload(t, okTask)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
	h.prov.sess.events = []provider.Event{turnEnd("6")}

	err := orch.Reconcile(context.Background())
	require.Error(t, err, "the claimed run cannot be resumed")
	require.Equal(t, map[string]int{"ok": 1, "error": 1}, m.reconcileCounts())
}

// Recovered in finalizing reports exactly one done, via markReconciledDone.
func TestMetrics_ReconciledFinalizingDoneCountedOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	m := newRecMetrics()
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   newRecSubstrate(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
		Metrics:     m,
	})

	task := issueTask()
	task.Kind = "chat"
	task.ChatSessionID = "chat-1"
	task.RepoURL = ""
	task.Branch = ""
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID:          task.RunID,
		TaskID:      task.TaskID,
		Kind:        journal.RunKind(task.Kind),
		WorkspaceID: task.WorkspaceID,
		AgentID:     task.AgentID,
		Profile:     "default",
		Payload:     sanitizedPayload(t, task),
		Deadline:    time.Now().UTC().Add(time.Hour),
		Status:      statusFinalizing,
	}))

	require.NoError(t, orch.Reconcile(context.Background()))
	require.Equal(t, map[string]int{"done": 1}, m.runStates())

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
}

func TestMetrics_SSELagObserved(t *testing.T) {
	h := newHarness(t, testConfig())
	m := newRecMetrics()
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   newRecSubstrate(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
		Metrics:     m,
	})
	task := issueTask()
	task.Kind = "chat"
	task.ChatSessionID = "chat-1"
	task.RepoURL = ""
	task.Branch = ""
	h.prov.sess.events = []provider.Event{
		{ID: "1", Kind: provider.EventMessagePart, Text: "hi", Timestamp: time.Now().Add(-5 * time.Second)},
		turnEnd("2"),
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))
	lags := m.sseLags()
	require.Len(t, lags, 1, "only events with a timestamp are observed")
	require.GreaterOrEqual(t, lags[0], 4.0)
	require.Less(t, lags[0], 60.0)
}

func TestReloadConfig_SwapsProfilesAndBindings(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())

	name, profile, _, _, err := orch.resolveProfile("agent-1")
	require.NoError(t, err)
	require.Equal(t, "default", name)
	require.Equal(t, "model-a", profile.Model)

	next := testConfig()
	next.Profiles = map[string]config.Profile{
		"default": {ActorTemplate: "tmpl-a", Model: "model-a"},
		"fast":    {ActorTemplate: "tmpl-b", Model: "model-b"},
	}
	next.DefaultProfile = "fast"
	next.Bindings = map[string]config.Binding{"agent-2": {Profile: "default"}}
	orch.ReloadConfig(next)

	name, profile, _, _, err = orch.resolveProfile("agent-1")
	require.NoError(t, err)
	require.Equal(t, "fast", name)
	require.Equal(t, "model-b", profile.Model)

	name, profile, _, _, err = orch.resolveProfile("agent-2")
	require.NoError(t, err)
	require.Equal(t, "default", name)
	require.Equal(t, "model-a", profile.Model)
}

func TestReloadConfig_RaceFreeConcurrentReaders(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())

	next := testConfig()
	next.Profiles = map[string]config.Profile{
		"default": {ActorTemplate: "tmpl-a", Model: "model-b"},
	}
	next.DefaultProfile = "default"

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			orch.ReloadConfig(next)
		}
	}()

	var wg sync.WaitGroup
	// require.* is not goroutine-safe: collect failures, assert on the test goroutine.
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			for range 200 {
				name, p, _, _, err := orch.resolveProfile("agent-1")
				if err != nil {
					errs <- err
					return
				}
				if name != "default" || p.Model == "" {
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
	<-done
}

// Shutdown stops new claims without cancelling the in-flight run (detached run context).
func TestClaimLoop_ShutdownDrainsInFlightRun(t *testing.T) {
	h := newHarness(t, testConfig())
	h.cfg.Substrate.RunDeadline = 10 * time.Second
	orch := h.orchestrator(newRecSubstrate())

	task := issueTask()
	task.Kind = "chat"
	task.ChatSessionID = "chat-1"
	task.RepoURL = ""
	task.Branch = ""
	h.mc.claimQueue = []multicaclient.Task{task}

	started := make(chan struct{})
	var once sync.Once
	h.prov.sess.onSend = func(string) { once.Do(func() { close(started) }) }
	gate := make(chan struct{})
	h.prov.sess.eventsGate = gate
	h.prov.sess.events = []provider.Event{turnEnd("2")}

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan error, 1)
	go func() { loopDone <- orch.ClaimLoop(ctx) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("run never started")
	}

	// Cancel the loop while the run is mid-stream.
	cancel()
	close(gate)

	select {
	case err := <-loopDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("claim loop did not drain the in-flight run")
	}

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Empty(t, h.mc.failedSnapshot(), "the drained run was not failed by shutdown")
}

func TestHeartbeatLoop_RecordsLastHeartbeatImmediately(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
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
