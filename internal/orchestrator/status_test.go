package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Events blocks forever, so only the status poll can end the run.
func stalledSession(h *harness) {
	h.prov.sess.eventsCh = make(chan provider.Event)
}

func streamingHarness(t *testing.T) (*harness, *Orchestrator, *recSubstrate, journal.Run) {
	t.Helper()
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond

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
	// CreateActor leaves the fake actor SUSPENDED; resume it so a later suspend
	// is an observable state transition (and a missing call would fail).
	_, err := sub.Client.ResumeActor(context.Background(), r.ActorName)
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

	st, serr := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, serr)
	require.Equal(t, "SUSPENDED", st.State, "a cancellation suspends the actor so work stays recoverable")
	require.Contains(t, sub.callSnapshot(), "SuspendActor")
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
}

func TestStreamLoop_DeletedTaskDeletesActor(t *testing.T) {
	h, orch, sub, r := streamingHarness(t)
	h.mc.taskStatusErr = &multicaclient.APIError{Status: 404, Method: "GET", Path: "/status"}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, errTaskDeleted)
	require.True(t, isRemoteTermination(err))

	require.Equal(t, 1, h.prov.sess.abortCount())
	require.Empty(t, h.mc.cancelAckSnapshot(), "a deleted task is not acknowledged as cancelled")
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor",
		"a deleted task has no owner for partial work, so its actor is deleted immediately")
	require.NotContains(t, sub.callSnapshot(), "SuspendActor",
		"deletion is immediate, not a suspend-then-delete")

	got, gerr := h.store.Run(context.Background(), r.ID)
	require.NoError(t, gerr)
	require.Equal(t, statusCancelled, got.Status)
}

// Or dead Secrets accumulate forever.
func TestStreamLoop_DeletedTaskDeletesTokenSecret(t *testing.T) {
	h, orch, sub, r := streamingHarness(t)
	h.mc.taskStatusErr = &multicaclient.APIError{Status: 404, Method: "GET", Path: "/status"}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, errTaskDeleted)

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
	want := substrate.TaskTokenCredentialRef(h.cfg.Substrate.CredentialNamespace, r.ActorName)
	require.Equal(t, []secretDelete{{namespace: want.Namespace, name: want.Secret}}, h.creds.deleteSnapshot())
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

			st, serr := sub.ActorState(context.Background(), r.ActorName)
			require.NoError(t, serr)
			require.Equal(t, "SUSPENDED", st.State)
			require.Contains(t, sub.callSnapshot(), "SuspendActor")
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

// Never a failed run, never an error transcript.
func TestStreamLoop_InterruptedTurnCancels(t *testing.T) {
	h, orch, sub, r := streamingHarness(t)
	h.prov.sess.eventsCh = nil
	h.prov.sess.events = []provider.Event{{
		ID: "2", Kind: provider.EventError, Text: "user", Cancelled: true,
	}}

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, errRunCancelled)
	require.Equal(t, 1, h.prov.sess.abortCount())
	require.Empty(t, h.mc.transcriptSnapshot(), "an interruption is not an error transcript")
	require.Empty(t, h.mc.cancelAckSnapshot(), "the server still reports running, so nothing is acknowledged")

	got, gerr := h.store.Run(context.Background(), r.ID)
	require.NoError(t, gerr)
	require.Equal(t, statusCancelled, got.Status)

	st, serr := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, serr)
	require.Equal(t, "SUSPENDED", st.State)
	require.Contains(t, sub.callSnapshot(), "SuspendActor")
}

// When Multica also reports cancelled, ack exactly once.
func TestStreamLoop_InterruptedTurnAcksObservedCancel(t *testing.T) {
	h, orch, _, r := streamingHarness(t)
	h.prov.sess.eventsCh = nil
	h.prov.sess.events = []provider.Event{{
		ID: "2", Kind: provider.EventError, Text: "user", Cancelled: true,
	}}
	h.mc.setTaskStatus("cancelled")

	err := orch.streamLoop(context.Background(), &r, h.prov.sess, &turnState{Cursor: r.EventCursor})
	require.ErrorIs(t, err, errRunCancelled)
	require.Len(t, h.mc.cancelAckSnapshot(), 1)
}

// Remote cancellation is terminal server-side; never FailTask.
func TestHandleTask_CancelDoesNotFailTask(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond

	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	h.mc.setTaskStatus("cancelled")
	stalledSession(h)

	err := orch.HandleTask(context.Background(), task)
	require.ErrorIs(t, err, errRunCancelled)
	require.True(t, isRemoteTermination(err))

	require.Empty(t, h.mc.failedSnapshot(), "a cancelled task is never reported as failed")
	got, gerr := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, gerr)
	require.Equal(t, statusCancelled, got.Status)
	require.Len(t, h.mc.cancelAckSnapshot(), 1)
}

// Covers the run-goroutine path, not just HandleTask.
func TestClaimLoop_RemoteTerminationDoesNotFailTask(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.taskStatusInterval = 5 * time.Millisecond

	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	h.mc.claimQueue = []multicaclient.Task{task}
	h.mc.setTaskStatus("cancelled")
	stalledSession(h)

	require.NoError(t, orch.ClaimLoop(context.Background()))
	require.Empty(t, h.mc.failedSnapshot(), "a remotely ended task is never reported as failed")

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)
}
