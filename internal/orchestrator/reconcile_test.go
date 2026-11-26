package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/ax/axtest"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

func updateRun(t *testing.T, h *harness, id string, fn func(*journal.Run) error) journal.Run {
	t.Helper()
	require.NoError(t, h.store.UpdateRun(context.Background(), id, fn))
	got, err := h.store.Run(context.Background(), id)
	require.NoError(t, err)
	return got
}

// leftoverRun seeds the run a previous process left behind for task: session
// "sess-1", the fields mutate sets, and its AX task.
func leftoverRun(t *testing.T, h *harness, sub ax.Client, task multicaclient.Task, mutate func(*journal.Run)) journal.Run {
	t.Helper()
	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		mutate(rr)
		return nil
	})
	seedTask(t, sub, h.cfg, r.ActorName)
	return r
}

// crashedRun seeds a leftover run whose AX task has crashed.
func crashedRun(t *testing.T, h *harness, task multicaclient.Task, mutate func(*journal.Run)) (*Orchestrator, *recAX, journal.Run) {
	t.Helper()
	base := axtest.New()
	sub := &recAX{Client: base, failOn: map[string]error{}}
	r := leftoverRun(t, h, sub, task, mutate)
	require.NoError(t, base.CrashTask(context.Background(), h.cfg.AX.Atespace, r.ActorName))
	return h.orchestrator(sub), sub, r
}

// sanitizedPayload marshals task as the journal persists it, without the task
// credential, exactly what a restart sees.
func sanitizedPayload(t *testing.T, task multicaclient.Task) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(task)
	require.NoError(t, err)
	return journal.SanitizePayload(raw)
}

const restartNoticeSuffix = "restart-issue-notice"

// A run Multica already ended while the bridge was down is torn down without
// reattaching its session or submitting a turn.
func TestReconcile_TerminalTaskIsNotReattached(t *testing.T) {
	for _, tc := range []struct {
		status     journal.RunStatus
		remote     string
		want       journal.RunStatus
		wantCancel int
	}{
		{statusStreaming, "completed", statusFailed, 0},
		{statusStreaming, "cancelled", statusCancelled, 1},
		{statusSubmitting, "failed", statusFailed, 0},
	} {
		t.Run(string(tc.status)+"/"+tc.remote, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			task := repoless(issueTask())
			r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
				rr.Status = tc.status
				rr.Payload = sanitizedPayload(t, task)
				rr.PendingSubmit = &journal.PendingSubmit{PendingID: "p", Text: "x", SentAt: time.Now().UTC()}
			})
			h.mc.setTaskStatus(tc.remote)

			require.NoError(t, orch.Reconcile(context.Background()))

			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Status)
			start, attach := h.prov.counts()
			require.Zero(t, start+attach, "no session is opened for an ended task")
			require.Zero(t, h.prov.sess.promptCount())
			require.Empty(t, h.mc.failedSnapshot(), "an ended task is never reported again")
			require.Len(t, h.mc.cancelAckSnapshot(), tc.wantCancel)
			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
		})
	}
}

// A submission past its window fails with one error transcript; the task is
// suspended, never deleted.
func TestReconcile_ExpiredSubmitFails(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{
			PendingID: "pending-1",
			Text:      "do the work",
			SentAt:    time.Now().UTC().Add(-3 * time.Minute),
		}
	})

	err := orch.Reconcile(context.Background())
	require.Error(t, err)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Nil(t, got.PendingSubmit)

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1, "exactly one error transcript")
	require.Equal(t, "error", posts[0].msg.Type)

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteTask")
}

// Events at or below the durable cursor are not reposted, and the completion
// skips the issue transition the lost credential would need.
func TestReconcile_ResumesStreamingFromCursor(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})

	h.prov.sess.events = []provider.Event{
		msg("1", "one"),
		msg("2", "two"),
		msg("3", "three"),
		turnEndText("4", "one\ntwo\nthree"),
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 3, "two events plus the restart notice; the seen prefix is never reposted")
	require.Equal(t, []string{"task-1:sess-1:2", "task-1:sess-1:3", "task-1:" + restartNoticeSuffix}, []string{
		posts[0].msg.IdempotencyKey, posts[1].msg.IdempotencyKey, posts[2].msg.IdempotencyKey,
	})
	require.Equal(t, []string{"two", "three"}, []string{
		posts[0].msg.Content, posts[1].msg.Content,
	})
	require.Contains(t, posts[2].msg.Content, "in_review")

	require.Empty(t, h.mc.statusSnapshot(), "a restart has no task credential for an issue write")
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1, "the durable final text is reported with the PAT")
	require.Equal(t, "one\ntwo\nthree", completions[0].output, "turn_end carries the whole answer, including text seen before the restart")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, "4", got.EventCursor)
	require.Equal(t, "one\ntwo\nthree", got.FinalText)
}

// A resumed run whose stream is lost reports the loss once, without a second
// resume-failed notice.
func TestReconcile_ResumedStreamLostReportsOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	h.prov.sess.eventsErrs = []error{provider.ErrSessionGone}

	require.Error(t, orch.Reconcile(context.Background()))
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1, "one notice for the loss")
	require.Equal(t, workerLostNotice, posts[0].msg.Content)
	require.Len(t, h.mc.failedSnapshot(), 1)
}

// The resumed turn's final answer replaces stale durable FinalText.
func TestReconcile_ResumedStreamReplacesPersistedFinalText(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())

	leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.FinalText = "already streamed"
		rr.Payload = sanitizedPayload(t, task)
	})

	h.prov.sess.events = []provider.Event{msg("2", "and more"), turnEndText("3", "and more")}

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "and more", completions[0].output)
}

// The upload needs the lost task credential; completes with a notice naming that reason.
func TestReconcile_ResumedChatSkipsUploadsWithoutCredential(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
	})
	h.prov.sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}
	h.prov.sess.events = []provider.Event{
		msg("1", "here it is"),
		{ID: "2", Kind: provider.EventToolResult, Text: "wrote report.csv",
			Files: []provider.FileRef{{URI: "report.csv", Name: "report.csv"}}},
		turnEndText("3", "here it is"),
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Contains(t, completions[0].output, "here it is")
	require.Contains(t, completions[0].output, artifactReasonCredentialMissing)
	require.NotContains(t, completions[0].output, "delivery could not be confirmed")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
}

// Persisted outcome completes without re-streaming.
func TestReconcile_FinalizingChatCompletes(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "persisted reply"
		rr.EventCursor = "9"
	})

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "persisted reply", completions[0].output)
	require.Equal(t, r.TaskID, completions[0].task.TaskID)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
}

// The token a previous process left in the per-task Secret is cleared once
// the run is reconciled.
func TestReconcile_ClearsLeftoverTaskToken(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()
	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "persisted reply"
	})
	require.NoError(t, orch.rotateTaskToken(context.Background(), r.ActorName, task))

	require.NoError(t, orch.Reconcile(context.Background()))

	last, ok := h.creds.lastWrite()
	require.True(t, ok)
	require.Equal(t, "multica-task-token-"+r.ActorName, last.name)
	require.Empty(t, last.value)
}

// Autopilot and doc runs have no non-idempotent surface write, so a finalizing
// one completes like a chat run.
func TestReconcile_FinalizingAutopilotAndDocComplete(t *testing.T) {
	for _, task := range []multicaclient.Task{autopilotTask(), docTask()} {
		t.Run(task.Kind, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
				rr.Status = statusFinalizing
				rr.FinalText = "persisted reply"
				rr.Payload = sanitizedPayload(t, task)
			})

			require.NoError(t, orch.Reconcile(context.Background()))

			completions := h.mc.completionSnapshot()
			require.Len(t, completions, 1)
			require.Equal(t, "persisted reply", completions[0].output)
			require.Equal(t, r.TaskID, completions[0].task.TaskID)
			require.Empty(t, h.mc.statusSnapshot())
			require.Empty(t, h.mc.transcriptSnapshot(), "no issue restart notice")
			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusDone, got.Status)
		})
	}
}

// No task credential after restart: no issue transition; PAT completion + transcript notice.
func TestReconcile_FinalizingIssueDoesNotTransition(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "done"
		rr.IssueRevision = "7"
		rr.Payload = sanitizedPayload(t, task)
	})

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Empty(t, h.mc.statusSnapshot(), "no issue transition may be attempted without a task credential")

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1, "completion is PAT-only and must still run")
	require.Equal(t, "done", completions[0].output)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Contains(t, strings.ToLower(posts[0].msg.Content), "restart")
	require.Equal(t, r.TaskID+":"+restartNoticeSuffix, posts[0].msg.IdempotencyKey)

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
}

// A durably finalizing run's completion can be a replay: the previous process
// completed the task but died before the done-mark committed. When Multica
// definitively refuses the replay (the task is already terminal server-side),
// the run is finished, not reported as a failure, and the restart notice is
// skipped — the original process did advance the issue.
func TestReconcile_FinalizingIssueCompletionRefusedMarksDone(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "done"
		rr.IssueRevision = "7"
		rr.Payload = sanitizedPayload(t, task)
	})
	h.mc.completeErr = &multicaclient.APIError{
		Status: http.StatusConflict,
		Method: http.MethodPost,
		Path:   "/api/daemon/tasks/" + task.TaskID + "/complete",
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Equal(t, 1, h.mc.completionAttempts(), "the replayed completion was attempted once")
	require.Empty(t, h.mc.failedSnapshot(), "no FailTask for a task the server already ended")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status, "the remote outcome is authoritative; the run is done")

	require.Empty(t, h.mc.transcriptSnapshot(),
		"the restart notice must not be posted: the original completion already advanced the issue")
}

// Squad delivery is not idempotent; never replay.
func TestReconcile_FinalizingSquadDoesNotReplay(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := squadTask()

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "OUTCOME: action\nREASON: delegate\nDo the work"
		rr.IssueRevision = "7"
	})

	err := orch.Reconcile(context.Background())
	require.Error(t, err)

	require.Zero(t, h.mc.postCommentAttempts(), "delegation comments must never be replayed")
	require.Zero(t, h.mc.evaluationAttempts(), "evaluations must never be replayed")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)

	require.Len(t, h.mc.failedSnapshot(), 1, "the run is reported once with the PAT")

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Contains(t, strings.ToLower(posts[0].msg.Content), "restart")

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
}

// Neither variant can resume without the claim's task credential.
func TestReconcile_ClaimedFailsWithoutToken(t *testing.T) {
	cases := []struct {
		name     string
		deadline time.Duration
	}{
		{"unexpired", time.Hour},
		{"expired", -time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			task := repoless(issueTask())

			r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
				rr.Deadline = time.Now().UTC().Add(tc.deadline)
			})

			err := orch.Reconcile(context.Background())
			require.Error(t, err)

			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusFailed, got.Status)
			require.Len(t, h.mc.failedSnapshot(), 1, "the claim is failed with the PAT")

			posts := h.mc.transcriptSnapshot()
			require.Len(t, posts, 1)
			require.Equal(t, "error", posts[0].msg.Type)
		})
	}
}

func TestReconcile_StreamingAttachFailureFails(t *testing.T) {
	cases := []struct {
		name      string
		sessionID string
		attachErr error
	}{
		{"attach error", "sess-1", fmt.Errorf("session gone: %w", provider.ErrSessionGone)},
		{"no session id", "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			task := repoless(issueTask())

			r := seedRun(t, h, task, "fp", tc.sessionID)
			r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
				rr.Status = statusStreaming
				return nil
			})
			seedTask(t, sub, h.cfg, r.ActorName)
			h.prov.attachErr = tc.attachErr

			err := orch.Reconcile(context.Background())
			require.Error(t, err)

			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusFailed, got.Status)

			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))

			require.Len(t, h.mc.transcriptSnapshot(), 1, "the failure is reported once")
		})
	}
}

// A transient router error while re-attaching must not fail a recoverable run.
func TestReconcile_StreamingAttachTransientRecovers(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	h.prov.attachErrs = []error{errors.New("router returned HTTP 503")}
	h.prov.sess.events = []provider.Event{
		msg("2", "resumed work"),
		turnEndText("3", "resumed work"),
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	start, attach := h.prov.counts()
	require.Equal(t, 2, attach)
	require.Equal(t, 0, start)
}

// A turn that settled while the bridge was down is finalized from session
// history; the live stream cannot replay it.
func TestReconcile_StreamingEndedWhileAway(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})

	h.prov.sess.waitIdle = true
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
		{ID: "msg_a0", Role: "assistant", Text: "earlier narration"},
		{ID: "msg_a1", Role: "assistant", Text: "recovered turn text"},
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1, "the recovered turn completes through the PAT")
	require.Equal(t, "recovered turn text", completions[0].output)
	// Only the restart notice: the issue transition needs the lost credential.
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "task-1:restart-issue-notice", posts[0].msg.IdempotencyKey)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, "recovered turn text", got.FinalText)
}

// An idle session with no assistant text fails the run visibly.
func TestReconcile_StreamingEndedWhileAwayNoOutput(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
	})

	h.prov.sess.waitIdle = true
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
	}

	err := orch.Reconcile(context.Background())
	require.Error(t, err, "an idle session with no turn output must fail the run")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Len(t, h.mc.failedSnapshot(), 1, "the failure is reported through the PAT")
}

// Remote termination wins over local reconstruction.
func TestReconcile_StreamingEndedWhileAwayCancelled(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
	})

	h.prov.sess.waitIdle = true
	h.mc.taskStatus = "cancelled"

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status, "remote cancellation wins over history reconstruction")
	require.NotContains(t, sub.callSnapshot(), "CompleteTask")
}

// A history match confirms the ambiguous submission without resending it.
func TestReconcile_SubmittingHistoryMatchResumes(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{
			PendingID: "pending-1",
			Text:      "do the work",
			SentAt:    time.Now().UTC(),
		}
	})

	h.prov.sess.history = []provider.Message{{ID: "m1", Role: "user", Text: "do the work", Timestamp: time.Now()}}
	h.prov.sess.events = []provider.Event{turnEnd("5")}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Zero(t, h.prov.sess.promptCount(), "a confirmed submission must never be resent")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Nil(t, got.PendingSubmit)
}

// A young submission without a history match expires within its window.
func TestReconcile_SubmittingHistoryMissExpires(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.submitWindow = 500 * time.Millisecond
	task := repoless(issueTask())

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{
			PendingID: "pending-1",
			Text:      "do the work",
			SentAt:    time.Now().UTC(),
		}
	})

	require.Error(t, orch.Reconcile(context.Background()))

	require.Zero(t, h.prov.sess.promptCount(), "a pending submission must never be resent")
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Nil(t, got.PendingSubmit)
	require.Len(t, h.mc.failedSnapshot(), 1, "the failure is reported with the PAT")

	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
}

// A cancelled run's teardown may not have finished before the restart: the
// sweep aborts the turn and suspends the task, never deletes it, even when
// the attach or the abort fails.
func TestReconcile_CancelledRunSwept(t *testing.T) {
	for _, tc := range []struct {
		name       string
		attachErr  error
		abortErr   error
		wantAborts int
	}{
		{name: "clean", wantAborts: 1},
		{name: "attach fails", attachErr: errors.New("session gone")},
		{name: "abort fails", abortErr: errors.New("abort failed"), wantAborts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			orch.cancelWait = time.Millisecond
			orch.attachBackoff = time.Millisecond

			r := leftoverRun(t, h, sub, repoless(issueTask()), func(rr *journal.Run) {
				rr.Status = statusCancelled
				rr.EventCursor = "1"
			})
			h.prov.attachErr = tc.attachErr
			h.prov.sess.abortErr = tc.abortErr
			h.prov.sess.events = []provider.Event{turnEnd("2")}

			require.NoError(t, orch.Reconcile(context.Background()))
			require.Equal(t, tc.wantAborts, h.prov.sess.abortCount())

			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusCancelled, got.Status)
			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
			require.NotContains(t, sub.callSnapshot(), "DeleteTask")
		})
	}
}

// Both runs are processed; the errors are joined.
func TestReconcile_ContinuesAfterRunFailure(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)

	first := repoless(issueTask())
	firstRun := seedRun(t, h, first, "fp", "sess-1")

	second := first
	second.RunID = "run-2"
	second.TaskID = "task-2"
	secondRun := seedRun(t, h, second, "fp", "sess-1")

	err := orch.Reconcile(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), firstRun.ID)
	require.Contains(t, err.Error(), secondRun.ID)

	for _, id := range []string{firstRun.ID, secondRun.ID} {
		got, err := h.store.Run(context.Background(), id)
		require.NoError(t, err)
		require.Equal(t, statusFailed, got.Status)
	}
	require.Len(t, h.mc.failedSnapshot(), 2, "each failed run reports with the PAT")
}

// A restart has no task credential, so a crashed streaming run is failed for
// Multica to trigger again, never retried; the crashed task is deleted.
func TestReconcile_CrashedRunFailsWithoutRetry(t *testing.T) {
	h := newHarness(t, testConfig())
	task := repoless(issueTask())
	orch, sub, r := crashedRun(t, h, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
	})

	require.Error(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Len(t, h.mc.failedSnapshot(), 1)
	require.Zero(t, h.prov.sess.promptCount(), "no turn is submitted without a task credential")
	require.Zero(t, h.prov.startCalls)
	calls := sub.callSnapshot()
	require.Equal(t, []string{"GetTask", "DeleteTask", "DeleteGateway"}, calls[:3])
	require.NotContains(t, calls, "CreateTask")
}

// A crashed run whose outcome is durable gets its task recreated and is
// completed from the journal.
func TestReconcile_CrashedFinalizingRunCompletes(t *testing.T) {
	h := newHarness(t, testConfig())
	task := repoless(issueTask())
	orch, sub, r := crashedRun(t, h, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "done before the crash"
		rr.Payload = sanitizedPayload(t, task)
	})

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, []string{"GetTask", "DeleteTask", "DeleteGateway", "GetGateway", "CreateGateway", "CreateTask", "ResumeTask"}, sub.callSnapshot()[:7])
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "done before the crash", completions[0].output)
	require.Zero(t, h.prov.sess.promptCount())
}

// Recreating the crashed task waits out a temporarily full worker pool.
// A pool that stays full past the reconcile grace still leaves the run failed.
func TestHandleCrash_FullPoolPastGraceStillFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	task := repoless(issueTask())
	orch, sub, r := crashedRun(t, h, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.Payload = sanitizedPayload(t, task)
	})
	orch.taskSettleInterval = time.Millisecond
	full := &resumeFailing{Client: sub.Client, code: codes.ResourceExhausted}
	full.left.Store(1 << 30)
	sub.Client = full

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.Error(t, orch.handleCrash(ctx, &r))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status, "the terminal write runs on a detached context")
	require.NotEmpty(t, h.mc.failedSnapshot())
}

func TestHandleCrash_RecreateResumeRetriesPoolSaturation(t *testing.T) {
	h := newHarness(t, testConfig())
	task := repoless(issueTask())
	orch, sub, r := crashedRun(t, h, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.Payload = sanitizedPayload(t, task)
	})
	orch.taskSettleInterval = time.Millisecond

	exhausted := &resumeOnceFailing{Client: sub.Client, code: codes.ResourceExhausted}
	sub.Client = exhausted

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NoError(t, orch.handleCrash(context.Background(), &r),
		"a temporarily full pool must be retried, not fail crash recovery")
	require.True(t, exhausted.fired.Load(), "the exhausted resume must have been attempted")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFinalizing, got.Status)
}

func TestTTLReaperDeletesStaleActor(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.ttlInterval = time.Millisecond

	now := time.Now().UTC()
	require.NoError(t, h.store.TouchActor(context.Background(), "stale-actor", now.Add(-8*24*time.Hour)))
	require.NoError(t, h.store.TouchActor(context.Background(), "live-actor", now.Add(-8*24*time.Hour)))
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID: "run-live", TaskID: "task-live", Kind: "issue", Profile: "default",
		ActorName: "live-actor", Payload: json.RawMessage(`{}`),
		Deadline: now.Add(time.Hour), Status: statusStreaming,
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		orch.TTLReaper(ctx)
	}()

	futureCutoff := func() []string {
		stale, err := h.store.StaleActors(context.Background(), now.Add(time.Hour))
		require.NoError(t, err)
		return stale
	}
	require.Eventually(t, func() bool {
		return !slices.Contains(futureCutoff(), "stale-actor")
	}, 2*time.Second, time.Millisecond, "the stale actor's activity row must be deleted")

	cancel()
	<-done

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteTask")

	require.Contains(t, futureCutoff(), "live-actor", "an actor with an in-flight run must be skipped")
}

func TestTTLReaperDeletesTokenSecret(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)

	now := time.Now().UTC()
	require.NoError(t, h.store.TouchActor(context.Background(), "stale-actor", now.Add(-8*24*time.Hour)))

	require.NoError(t, orch.reapStaleTasks(context.Background()))

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteTask")
	want := kube.TaskTokenCredentialRef(h.cfg.Credentials.Namespace, "stale-actor")
	require.Equal(t, []secretDelete{{namespace: want.Namespace, name: want.Secret}}, h.creds.deleteSnapshot())
}

// A pre-upgrade shared issue task (named without the agent) is left alone by
// new claims and ages out through the TTL sweep.
func TestTTLReaper_ReapsLegacySharedIssueTask(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()
	legacy, err := ax.TaskName(testRuntimeKey, "issue", task.IssueID)
	require.NoError(t, err)
	seedTask(t, sub, h.cfg, legacy)
	require.NoError(t, h.store.TouchActor(context.Background(), legacy, time.Now().UTC().Add(-8*24*time.Hour)))

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.NotEqual(t, legacy, taskName(task))
	_, err = sub.GetTask(context.Background(), h.cfg.AX.Atespace, legacy)
	require.NoError(t, err, "a new claim does not touch the legacy task")

	require.NoError(t, orch.reapStaleTasks(context.Background()))
	_, err = sub.GetTask(context.Background(), h.cfg.AX.Atespace, legacy)
	require.ErrorIs(t, err, ax.ErrNotFound)
	_, err = sub.GetTask(context.Background(), h.cfg.AX.Atespace, taskName(task))
	require.NoError(t, err, "the live per-agent task is kept")
}

// A cancelled run is not in flight, so its actor is stale-reapable.
func TestTTLReaper_ReapsCancelledRunActor(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)

	now := time.Now().UTC()
	require.NoError(t, h.store.TouchActor(context.Background(), "cancelled-actor", now.Add(-8*24*time.Hour)))
	require.NoError(t, h.store.TouchActor(context.Background(), "streaming-actor", now.Add(-8*24*time.Hour)))
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID: "run-cancelled", TaskID: "task-cancelled", Kind: "issue", Profile: "default",
		ActorName: "cancelled-actor", Payload: json.RawMessage(`{}`),
		Deadline: now.Add(time.Hour), Status: statusCancelled,
	}))
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID: "run-streaming", TaskID: "task-streaming", Kind: "issue", Profile: "default",
		ActorName: "streaming-actor", Payload: json.RawMessage(`{}`),
		Deadline: now.Add(time.Hour), Status: statusStreaming,
	}))

	require.NoError(t, orch.reapStaleTasks(context.Background()))

	stale, err := h.store.StaleActors(context.Background(), now.Add(time.Hour))
	require.NoError(t, err)
	require.NotContains(t, stale, "cancelled-actor", "a cancelled run must not keep its actor alive")
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteTask")

	require.Contains(t, stale, "streaming-actor", "an in-flight run still owns its actor")
}

// A resumed stream starts after the durable cursor, so the streamed text lacks
// what was posted before the restart; the completed turn's history message has
// the final answer and is reported instead.
func TestReconcile_ResumedStreamCompletesWithHistoryText(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	h.prov.sess.events = []provider.Event{msg("1", "one"), msg("2", "two"), turnEndText("3", "one\ntwo")}
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
		{ID: "msg_a1", Role: "assistant", Text: "onetwo"},
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "onetwo", completions[0].output)
	posts := h.mc.transcriptSnapshot()
	require.Equal(t, "task-1:sess-1:2", posts[0].msg.IdempotencyKey, "the replayed tail is still posted once")
}

func TestReconcile_ResumedStreamReportsUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	h.prov.sess.events = []provider.Event{
		msg("1", "one"), msg("2", "two"),
		{ID: "3", Kind: provider.EventTurnEnd, Usage: []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2}}},
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2},
	}, reports[0].entries)
	require.Len(t, h.mc.completionSnapshot(), 1)
}

// A finalizing run reports the usage journaled with its terminal event.
func TestReconcile_FinalizingReportsJournaledUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()
	leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "persisted reply"
		rr.Usage = []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 4}, {Model: "claude-sonnet-4-5", OutputTokens: 2}}
	})

	require.NoError(t, orch.Reconcile(context.Background()))

	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 4, OutputTokens: 2},
	}, reports[0].entries)
	require.Len(t, h.mc.completionSnapshot(), 1)
}

// A turn that ended while the bridge was down takes its answer and usage from
// the terminal event the agent server logged, ahead of history.
func TestReconcile_StreamingEndedWhileAwayReportsTerminalUsage(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())
	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 9, OutputTokens: 3}}
	h.prov.sess.waitIdle = true
	h.prov.sess.latestID = "3"
	h.prov.sess.eventScripts = [][]provider.Event{{{ID: "3", Kind: provider.EventTurnEnd, Text: "the answer", Usage: usage}}}
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
		{ID: "msg_a1", Role: "assistant", Text: "older text"},
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Equal(t, []string{"2"}, h.prov.sess.sinceIDs, "only the terminal event is read")
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "the answer", completions[0].output)
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 9, OutputTokens: 3},
	}, reports[0].entries)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, "3", got.EventCursor)
	require.Equal(t, usage, got.Usage)
}

// A turn whose unseen terminal event is an error fails the run with its usage
// journaled and reported once, instead of completing from history.
func TestReconcile_StreamingFailedWhileAwayFailsRun(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())
	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 9, OutputTokens: 3}}
	h.prov.sess.waitIdle = true
	h.prov.sess.latestID = "3"
	h.prov.sess.eventScripts = [][]provider.Event{{{ID: "3", Kind: provider.EventError, Text: "model exploded", Usage: usage}}}
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
		{ID: "msg_a1", Role: "assistant", Text: "partial text"},
	}

	require.ErrorContains(t, orch.Reconcile(context.Background()), "model exploded")

	require.Empty(t, h.mc.completionSnapshot())
	require.Len(t, h.mc.failedSnapshot(), 1)
	var errorPosts []string
	for _, tr := range h.mc.transcriptSnapshot() {
		if tr.msg.Type == "error" && tr.msg.IdempotencyKey == "task-1:sess-1:3" {
			errorPosts = append(errorPosts, tr.msg.Content)
		}
	}
	require.Equal(t, []string{"model exploded"}, errorPosts)
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 9, OutputTokens: 3},
	}, reports[0].entries)
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.False(t, got.TurnCompleted)
	require.Equal(t, "3", got.EventCursor)
	require.Equal(t, usage, got.Usage)
}

// A cancelled turn found in the event log takes the cancel path.
func TestReconcile_StreamingCancelledWhileAwayCancelsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())
	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
	})
	h.prov.sess.waitIdle = true
	h.prov.sess.latestID = "3"
	h.prov.sess.eventScripts = [][]provider.Event{{{ID: "3", Kind: provider.EventError, Text: "user", Cancelled: true}}}
	h.prov.sess.history = []provider.Message{{ID: "msg_a1", Role: "assistant", Text: "partial text"}}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Empty(t, h.mc.completionSnapshot())
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)
	require.Len(t, h.mc.failedSnapshot(), 1, "a running task's interrupted turn is failed so it does not hang")
}

// A follow-up that failed while the bridge was down keeps the turn completed
// before it.
func TestReconcile_FollowUpFailedWhileAwayKeepsCompletedTurn(t *testing.T) {
	h := newHarness(t, usageConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := repoless(issueTask())
	r := followUpRun(t, h, sub, task, func(rr *journal.Run) { rr.Status = statusStreaming })
	usage := []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5}}
	h.prov.sess.waitIdle = true
	h.prov.sess.latestID = "4"
	h.prov.sess.eventScripts = [][]provider.Event{{{ID: "4", Kind: provider.EventError, Text: "model exploded", Usage: usage}}}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Equal(t, []string{restartSupplementNotice}, supplementNotices(h, task, "restart-supplement"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "first answer", completions[0].output)
	require.Empty(t, h.mc.failedSnapshot())
	reports := h.mc.usageSnapshot()
	require.Len(t, reports, 1)
	require.Equal(t, []multicaclient.UsageEntry{
		{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 20, OutputTokens: 10},
	}, reports[0].entries, "the failed follow-up's usage is billed with the completed turn")
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, "first answer", got.FinalText)
	require.Equal(t, "4", got.EventCursor)
}

// followUpRun seeds a run whose first turn completed and whose follow-up turn
// was in flight when the bridge stopped.
func followUpRun(t *testing.T, h *harness, sub ax.Client, task multicaclient.Task, mutate func(*journal.Run)) journal.Run {
	t.Helper()
	return leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Payload = sanitizedPayload(t, task)
		rr.FinalText = "first answer"
		rr.TurnCompleted = true
		rr.EventCursor = "2"
		rr.Usage = []provider.Usage{{Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5}}
		mutate(rr)
	})
}

// A follow-up a restart interrupted completes the run with the turn completed
// before it, whatever would otherwise fail the run.
func TestReconcile_InterruptedFollowUpKeepsCompletedTurn(t *testing.T) {
	for name, tc := range map[string]struct {
		status    journal.RunStatus
		sentAgo   time.Duration
		attachErr error
	}{
		"expired follow-up submission":     {status: statusSubmitting, sentAgo: 3 * time.Minute},
		"unconfirmed follow-up submission": {status: statusSubmitting},
		"follow-up session gone":           {status: statusStreaming, attachErr: fmt.Errorf("gone: %w", provider.ErrSessionGone)},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, usageConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			orch.submitWindow = 500 * time.Millisecond
			task := repoless(issueTask())
			r := followUpRun(t, h, sub, task, func(rr *journal.Run) {
				rr.Status = tc.status
				if tc.status == statusSubmitting {
					rr.PendingSubmit = &journal.PendingSubmit{PendingID: "pending-2", Text: "follow-up", SentAt: time.Now().UTC().Add(-tc.sentAgo)}
				}
			})
			h.prov.attachErr = tc.attachErr

			require.NoError(t, orch.Reconcile(context.Background()))

			require.Equal(t, []string{restartSupplementNotice}, supplementNotices(h, task, "restart-supplement"))
			completions := h.mc.completionSnapshot()
			require.Len(t, completions, 1)
			require.Equal(t, "first answer", completions[0].output)
			require.Empty(t, h.mc.failedSnapshot())
			reports := h.mc.usageSnapshot()
			require.Len(t, reports, 1)
			require.Equal(t, []multicaclient.UsageEntry{
				{Provider: "anthropic", Model: "claude-sonnet-4-5", InputTokens: 10, OutputTokens: 5},
			}, reports[0].entries)
			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusDone, got.Status)
			require.Nil(t, got.PendingSubmit)
			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
		})
	}
}

// A follow-up the resumed stream sees through to turn_end completes with its
// own answer.
func TestReconcile_ResumedFollowUpCompletesWithItsAnswer(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	followUpRun(t, h, sub, task, func(rr *journal.Run) { rr.Status = statusStreaming })
	h.prov.sess.events = []provider.Event{msg("3", "second answer"), turnEndText("4", "second answer")}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Empty(t, supplementNotices(h, task, "restart-supplement"))
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "second answer", completions[0].output)
}

// A remote cancellation still wins over the completed turn.
func TestReconcile_InterruptedFollowUpRemoteCancelCancels(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := repoless(issueTask())
	r := followUpRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{PendingID: "pending-2", Text: "follow-up", SentAt: time.Now().UTC().Add(-3 * time.Minute)}
	})
	h.mc.setTaskStatus("cancelled")

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)
	require.Empty(t, h.mc.completionSnapshot())
	require.Empty(t, supplementNotices(h, task, "restart-supplement"))
}

// A task whose lock a run holds is never reaped, even before that run's
// journal row exists.
func TestTTLReaper_SkipsLockedTask(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)
	now := time.Now().UTC()
	require.NoError(t, h.store.TouchActor(context.Background(), "held-actor", now.Add(-8*24*time.Hour)))
	unlock, err := orch.taskLocks.lock(context.Background(), "held-actor")
	require.NoError(t, err)

	require.NoError(t, orch.reapStaleTasks(context.Background()))
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")

	unlock()
	require.NoError(t, orch.reapStaleTasks(context.Background()))
	require.Contains(t, sub.callSnapshot(), "DeleteTask")
	require.Empty(t, orch.taskLocks.locks, "the sweep leaves no lock entry behind")
}

// Startup recovery holds a leftover run's task lock until the run is
// reconciled, so a claim for that task waits while other tasks are not blocked.
func TestBeginReconcile_HoldsTaskLocksUntilReconciled(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	r := leftoverRun(t, h, sub, repoless(issueTask()), func(rr *journal.Run) { rr.Status = statusClaimed })

	reconcile, err := orch.BeginReconcile(context.Background())
	require.NoError(t, err)
	_, held := orch.taskLocks.tryLock(r.ActorName)
	require.False(t, held, "a claim for the recovering task must wait")
	unlockOther, ok := orch.taskLocks.tryLock("other-task")
	require.True(t, ok, "other tasks are not blocked")
	unlockOther()

	require.Error(t, reconcile(), "the claimed run is failed")
	unlock, ok := orch.taskLocks.tryLock(r.ActorName)
	require.True(t, ok, "the lock is released once the task's runs are reconciled")
	unlock()
}
