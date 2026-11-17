package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// A silently dead event stream must not leave the turn running to its
// deadline: once the quiet threshold passes and the agent loop is idle, the
// recovered outcome is persisted (durably finalizing) and streamLoop returns
// nil. streamLoop itself never completes the run — HandleTask's normal
// finalize does, WITH the live task, so the completion happens exactly once.
func TestStreamLoop_IdleWatchPersistsRecoveredTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.idleWatch = 20 * time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	r := streamingRun(t, h, task, "")

	stalled := make(chan provider.Event)
	h.prov.sess.eventsCh = stalled
	h.prov.sess.waitIdle = true
	h.prov.sess.history = []provider.Message{
		{ID: "u1", Role: "user", Text: "do it"},
		{ID: "a1", Role: "assistant", Text: "recovered answer"},
	}
	turn := &turnState{}

	require.NoError(t, orch.streamLoop(context.Background(), &r, h.prov.sess, turn))
	require.Equal(t, "recovered answer", turn.FinalText)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status, "the run is durably finalizing; the caller's finalize completes it")
	require.Equal(t, "recovered answer", got.FinalText)
}

// End-to-end regression for the recovered-turn handoff: a silent stream with
// an idle agent loop driven through HandleTask must complete the task exactly
// once. streamLoop persists the recovered outcome and returns; HandleTask's
// finalize runs with the live task (credentials present), so issue transitions
// and chat artifact delivery work. Before the probe/finalize split, both the
// idle probe and the finalize called CompleteTask, double-reporting the task.
func TestHandleTask_IdleRecoveredTurnCompletesOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.idleWatch = 20 * time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := chatTask()

	h.prov.sess.eventsCh = make(chan provider.Event) // a silent stream
	h.prov.sess.waitIdle = true
	h.prov.sess.history = []provider.Message{
		{ID: "u1", Role: "user", Text: task.ChatMessage},
		{ID: "a1", Role: "assistant", Text: "recovered answer"},
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, 1, h.mc.completionAttempts(), "the run must be completed exactly once")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, "recovered answer", r.FinalText)
	require.Empty(t, h.mc.failedSnapshot(), "the recovered run succeeds, never fails")
}

// A stream that goes quiet while the turn is still running must NOT be
// recovered: the probe deadline expires and streaming continues.
func TestStreamLoop_IdleWatchKeepsRunningTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.idleWatch = 20 * time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	r := streamingRun(t, h, task, "")

	stalled := make(chan provider.Event)
	h.prov.sess.eventsCh = stalled
	// waitIdle false and waitErr nil: the fake blocks until the probe context
	// expires, exactly like a busy agent loop.
	turn := &turnState{}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- orch.streamLoop(ctx, &r, h.prov.sess, turn) }()

	// Several probes must have run without recovering the run.
	require.Eventually(t, func() bool {
		got, err := h.store.Run(context.Background(), r.ID)
		return err == nil && got.Status == statusStreaming
	}, 2*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.False(t, turn.SawTurnEnd)
}

// A heartbeat ack carrying a pending model-list request is answered with the
// profile-backed catalog.
func TestSendHeartbeat_ReportsModelCatalog(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.heartbeatAck = multicaclient.HeartbeatAck{PendingModelList: &struct {
		ID string `json:"id"`
	}{ID: "req-1"}}

	orch.sendHeartbeat(context.Background())

	require.Len(t, h.mc.modelReports, 1)
	report := h.mc.modelReports[0]
	require.Equal(t, "rt-test", report.runtimeID)
	require.Equal(t, "req-1", report.requestID)
	require.True(t, report.supported)
	require.Empty(t, report.errMsg)
	require.NotEmpty(t, report.models)
	require.Equal(t, "model-a", report.models[0].ID)
	require.True(t, report.models[0].Default, "the default profile is badged")
}

func TestSendHeartbeat_NoPendingRequestSkipsReport(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())

	orch.sendHeartbeat(context.Background())

	require.Empty(t, h.mc.modelReports)
	require.NotZero(t, orch.LastHeartbeat())
}

// A runtime_gone ack is not a successful heartbeat: readiness gates on
// LastHeartbeat staleness, so a runtime whose server-side row is gone must
// degrade to stale instead of looking alive while receiving no claims.
func TestSendHeartbeat_RuntimeGoneIsNotAHeartbeatSuccess(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	h.mc.heartbeatAck = multicaclient.HeartbeatAck{RuntimeGone: true}

	orch.sendHeartbeat(context.Background())

	require.Zero(t, orch.LastHeartbeat())
}

// The model catalog collapses duplicate model strings across profiles into
// one entry and skips empty models; the default profile's badge survives.
func TestModelCatalog_DedupesAndSkipsEmpty(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	dup := testConfig()
	dup.Profiles["shared"] = config.Profile{Model: "model-a"}
	dup.Profiles["empty"] = config.Profile{Model: ""}
	dup.DefaultProfile = "shared"
	orch.ReloadConfig(dup)

	models, supported := orch.modelCatalog()
	require.True(t, supported)
	require.Len(t, models, 1)
	require.Equal(t, "model-a", models[0].ID)
	require.True(t, models[0].Default, "the duplicate from the default profile still badges Default")
}
