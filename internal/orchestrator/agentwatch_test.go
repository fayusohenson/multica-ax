package orchestrator

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// A silent stream with an idle agent loop persists the recovered turn as
// finalizing and returns; completing the run is left to the caller.
func TestStreamLoop_IdleWatchPersistsRecoveredTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.idleWatch = 20 * time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask()
	task.Repos = nil
	r := streamingRun(t, h, task, "")

	h.prov.sess.eventsCh = make(chan provider.Event)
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
	require.Equal(t, statusFinalizing, got.Status)
	require.Equal(t, "recovered answer", got.FinalText)
}

// Through HandleTask, a recovered silent turn is completed exactly once, by
// the normal finalize with the live task.
func TestHandleTask_IdleRecoveredTurnCompletesOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.idleWatch = 20 * time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := chatTask()

	h.prov.sess.eventsCh = make(chan provider.Event)
	h.prov.sess.waitIdle = true
	h.prov.sess.history = []provider.Message{
		{ID: "u1", Role: "user", Text: task.ChatMessage},
		{ID: "a1", Role: "assistant", Text: "recovered answer"},
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, 1, h.mc.completionAttempts())
	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, "recovered answer", r.FinalText)
	require.Empty(t, h.mc.failedSnapshot())
}

// A silent stream whose agent loop is still busy keeps streaming.
func TestStreamLoop_IdleWatchKeepsRunningTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.idleWatch = 20 * time.Millisecond
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask()
	task.Repos = nil
	r := streamingRun(t, h, task, "")

	// With waitIdle unset the fake WaitIdle blocks until the probe expires,
	// like a busy agent loop.
	h.prov.sess.eventsCh = make(chan provider.Event)
	turn := &turnState{}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- orch.streamLoop(ctx, &r, h.prov.sess, turn) }()

	require.Eventually(t, func() bool {
		got, err := h.store.Run(context.Background(), r.ID)
		return err == nil && got.Status == statusStreaming
	}, 2*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, statusStreaming, r.Status)
}

func TestSendHeartbeat_ReportsModelCatalog(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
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
	orch := h.orchestrator(newRecAX())

	orch.sendHeartbeat(context.Background())

	require.Empty(t, h.mc.modelReports)
	require.NotZero(t, orch.LastHeartbeat())
}

// A heartbeat 404 means the runtime row is gone; it clears LastHeartbeat, so
// readiness degrades.
func TestSendHeartbeat_RuntimeGoneIsNotAHeartbeatSuccess(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.sendHeartbeat(context.Background())
	require.NotZero(t, orch.LastHeartbeat())
	h.mc.heartbeatErr = &multicaclient.APIError{Status: http.StatusNotFound, Method: http.MethodPost, Path: "/api/daemon/heartbeat"}

	orch.sendHeartbeat(context.Background())

	require.Zero(t, orch.LastHeartbeat())
}

func TestMarkRuntimeGone_ClearsLastHeartbeat(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.sendHeartbeat(context.Background())
	require.NotZero(t, orch.LastHeartbeat())

	orch.MarkRuntimeGone("rt-test")

	require.Zero(t, orch.LastHeartbeat())
}

func TestModelCatalog_DedupesAndSkipsEmpty(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	dup := testConfig()
	dup.Profiles["shared"] = config.Profile{Model: "model-a"}
	dup.Profiles["empty"] = config.Profile{Model: ""}
	orch.ReloadConfig(dup)

	models := orch.modelCatalog("rt-test")
	require.Len(t, models, 1)
	require.Equal(t, "model-a", models[0].ID)
	require.True(t, models[0].Default)
}
