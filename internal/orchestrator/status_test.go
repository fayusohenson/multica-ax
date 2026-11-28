package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/google/ax/pkg/apis/v1alpha1"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// Events blocks forever, so only the status poll can end the run.
func stalledSession(h *harness) {
	h.prov.sess.eventsCh = make(chan agentapi.Event)
}

func streamingHarness(t *testing.T) (*harness, *Orchestrator, *recAX, journal.Run) {
	t.Helper()
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond

	task := repoless(issueTask())
	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		return nil
	})
	seedTask(t, sub, h.cfg, r.ActorName)
	// CreateTask leaves the fake task SUSPENDED; resume it so a later suspend
	// is an observable state transition (and a missing call would fail).
	_, err := sub.Client.ResumeTask(context.Background(), h.cfg.AX.Atespace, r.ActorName)
	require.NoError(t, err)
	stalledSession(h)
	return h, orch, sub, r
}

func TestStreamLoop_CancelFromMultica(t *testing.T) {
	h, orch, sub, r := streamingHarness(t)
	h.mc.setTaskStatus("cancelled")

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, errRunCancelled)
	require.True(t, isRemoteTermination(err))

	require.Equal(t, 1, h.prov.sess.abortCount(), "the provider turn must be aborted")
	require.Len(t, h.mc.cancelAckSnapshot(), 1, "a cancellation is acknowledged once")

	got, gerr := h.store.Run(context.Background(), r.ID)
	require.NoError(t, gerr)
	require.Equal(t, statusCancelled, got.Status)

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName), "a cancellation suspends the task so work stays recoverable")
	require.Contains(t, sub.callSnapshot(), "SuspendTask")
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteTask")
}

func TestStreamLoop_DeletedTaskDeletesActor(t *testing.T) {
	h, orch, sub, r := streamingHarness(t)
	h.mc.taskStatusErr = &multicaclient.APIError{Status: 404, Method: "GET", Path: "/status"}

	// Seed through the base client so the call snapshot stays clean.
	_, err := sub.Client.CreateGateway(context.Background(), &v1.Gateway{
		Metadata: &v1.ObjectMeta{Atespace: h.cfg.AX.Atespace, Name: r.ActorName},
		Spec:     &v1.GatewaySpec{},
	})
	require.NoError(t, err)

	err = orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, errTaskDeleted)
	require.True(t, isRemoteTermination(err))

	require.Equal(t, 1, h.prov.sess.abortCount())
	require.Empty(t, h.mc.cancelAckSnapshot(), "a deleted task is not acknowledged as cancelled")
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteTask",
		"a deleted task has no owner for partial work, so its actor is deleted immediately")
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteGateway",
		"the per-task gateway is dead weight once the task is gone")
	require.NotContains(t, sub.callSnapshot(), "SuspendTask",
		"deletion is immediate, not a suspend-then-delete")

	_, gerr := sub.Client.GetGateway(context.Background(), h.cfg.AX.Atespace, r.ActorName)
	require.ErrorIs(t, gerr, ax.ErrNotFound, "the task's gateway is deleted with it")
	want := config.TaskTokenCredentialRef(h.cfg.Credentials.Namespace, r.ActorName)
	require.Equal(t, []secretDelete{{namespace: want.Namespace, name: want.Secret}}, h.creds.deleteSnapshot())

	got, gerr := h.store.Run(context.Background(), r.ID)
	require.NoError(t, gerr)
	require.Equal(t, statusCancelled, got.Status)
}

func TestStreamLoop_ServerEndedTaskFailsWithoutReporting(t *testing.T) {
	for _, status := range []string{"failed", "completed"} {
		t.Run(status, func(t *testing.T) {
			h, orch, sub, r := streamingHarness(t)
			h.mc.setTaskStatus(status)

			err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
			require.ErrorIs(t, err, errRunStopped)

			require.Equal(t, 1, h.prov.sess.abortCount())
			require.Empty(t, h.mc.cancelAckSnapshot())
			require.Empty(t, h.mc.transcriptSnapshot(), "the bridge must not invent a transcript for a server-ended task")

			got, gerr := h.store.Run(context.Background(), r.ID)
			require.NoError(t, gerr)
			require.Equal(t, statusFailed, got.Status)

			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
			require.Contains(t, sub.callSnapshot(), "SuspendTask")
		})
	}
}

func TestStreamLoop_TransientStatusErrorKeepsStreaming(t *testing.T) {
	h, orch, _, r := streamingHarness(t)
	h.mc.taskStatusErr = errors.New("temporary network error")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := orch.streamLoop(ctx, &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Greater(t, h.mc.statusPollCount(), 0, "the poll must have run at least once")

	got, gerr := h.store.Run(context.Background(), r.ID)
	require.NoError(t, gerr)
	require.Equal(t, statusStreaming, got.Status)
}

// An interrupted turn is a cancellation, never an error transcript; the
// cancel is acknowledged only when Multica reports it too, a task Multica
// still reports running is failed so it does not hang, and an unknown status
// tries both.
func TestStreamLoop_InterruptedTurnCancels(t *testing.T) {
	for _, tc := range []struct {
		name         string
		serverStatus string
		statusErr    error
		wantAcks     int
		wantFails    int
	}{
		{name: "server still running", wantFails: 1},
		{name: "server reports cancelled", serverStatus: "cancelled", wantAcks: 1},
		{name: "server status unknown", statusErr: errors.New("temporary network error"), wantAcks: 1, wantFails: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, orch, sub, r := streamingHarness(t)
			h.prov.sess.eventsCh = nil
			h.prov.sess.events = []agentapi.Event{{ID: "2", Kind: agentapi.EventError, Text: "user", Cancelled: true}}
			if tc.serverStatus != "" {
				h.mc.setTaskStatus(tc.serverStatus)
			}
			h.mc.taskStatusErr = tc.statusErr

			err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
			require.ErrorIs(t, err, errRunCancelled)
			require.Equal(t, 1, h.prov.sess.abortCount())
			require.Empty(t, h.mc.transcriptSnapshot())
			require.Len(t, h.mc.cancelAckSnapshot(), tc.wantAcks)
			require.Len(t, h.mc.failedSnapshot(), tc.wantFails)

			got, gerr := h.store.Run(context.Background(), r.ID)
			require.NoError(t, gerr)
			require.Equal(t, statusCancelled, got.Status)

			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
		})
	}
}

// Remote cancellation is terminal server-side; never FailTask.
func TestHandleTask_CancelDoesNotFailTask(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond

	task := repoless(issueTask())
	h.mc.setTaskStatus("cancelled")
	stalledSession(h)

	err := orch.HandleTask(context.Background(), task)
	require.ErrorIs(t, err, errRunCancelled)
	require.True(t, isRemoteTermination(err))

	require.Empty(t, h.mc.failedSnapshot(), "a cancelled task is never reported as failed")
	got, gerr := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, gerr)
	require.Equal(t, statusCancelled, got.Status)
	require.Len(t, h.mc.cancelAckSnapshot(), 1)
}

// Covers the run-goroutine path, not just HandleTask.
func TestClaimLoop_RemoteTerminationDoesNotFailTask(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.taskStatusInterval = 5 * time.Millisecond

	task := repoless(issueTask())
	h.mc.claimQueue = []multicaclient.Task{task}
	h.mc.setTaskStatus("cancelled")
	stalledSession(h)

	require.NoError(t, orch.ClaimLoop(context.Background()))
	require.Empty(t, h.mc.failedSnapshot(), "a remotely ended task is never reported as failed")

	got, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)
}
