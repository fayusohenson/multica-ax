package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
	"github.com/fayusohenson/multica-substrate/internal/substrate/substratetest"
)

func updateRun(t *testing.T, h *harness, id string, fn func(*journal.Run) error) journal.Run {
	t.Helper()
	require.NoError(t, h.store.UpdateRun(context.Background(), id, fn))
	got, err := h.store.Run(context.Background(), id)
	require.NoError(t, err)
	return got
}

// Marshals as the journal persists it (AuthToken stripped); reconcile paths run without a task credential, like a restart.
func sanitizedPayload(t *testing.T, task multicaclient.Task) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(task)
	require.NoError(t, err)
	return journal.SanitizePayload(raw)
}

const restartNoticeSuffix = "restart-issue-notice"

// Unconfirmable after the window: one error transcript, actor suspended — never deleted.
func TestReconcile_ExpiredSubmitFails(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{
			PendingID: "pending-1",
			Text:      "do the work",
			SentAt:    time.Now().UTC().Add(-3 * time.Minute),
		}
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	err := orch.Reconcile(context.Background())
	require.Error(t, err)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Nil(t, got.PendingSubmit)

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1, "exactly one error transcript")
	require.Equal(t, "error", posts[0].msg.Type)

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
}

// The durable cursor is the seen mark; replayed prefix skipped; completion PAT-only, no issue transition, restart notice.
func TestReconcile_ResumesStreamingFromCursor(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	h.prov.sess.events = []provider.Event{
		msg("1", "one"),
		msg("2", "two"),
		msg("3", "three"),
		turnEnd("4"),
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 3, "two events plus the restart notice; the seen prefix is never reposted")
	require.Equal(t, []string{"task-1:2", "task-1:3", "task-1:" + restartNoticeSuffix}, []string{
		posts[0].msg.IdempotencyKey, posts[1].msg.IdempotencyKey, posts[2].msg.IdempotencyKey,
	})
	require.Equal(t, []string{"two", "three"}, []string{
		posts[0].msg.Content, posts[1].msg.Content,
	})
	require.Contains(t, posts[2].msg.Content, "in_review")

	require.Empty(t, h.mc.statusSnapshot(), "a restart has no task credential for an issue write")
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1, "the durable final text is reported with the PAT")
	require.Equal(t, "two\nthree", completions[0].output)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, "4", got.EventCursor)
	require.Equal(t, "two\nthree", got.FinalText)
}

// Durable FinalText seeds the resumed turn.
func TestReconcile_ResumedStreamKeepsPersistedFinalText(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.FinalText = "already streamed"
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	h.prov.sess.events = []provider.Event{msg("2", "and more"), turnEnd("3")}

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "already streamed\nand more", completions[0].output)
}

// The upload needs the lost task credential; completes with a notice naming that reason.
func TestReconcile_ResumedChatSkipsUploadsWithoutCredential(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := chatTask()

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
	h.prov.sess.fileContent = map[string][]byte{"report.csv": []byte("a,b")}
	h.prov.sess.events = []provider.Event{
		msg("1", "here it is"),
		{ID: "2", Kind: provider.EventToolResult, Text: "wrote report.csv",
			Files: []provider.FileRef{{URI: "report.csv", Name: "report.csv"}}},
		turnEnd("3"),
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
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := chatTask()

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusFinalizing
		rr.FinalText = "persisted reply"
		rr.EventCursor = "9"
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "persisted reply", completions[0].output)
	require.Equal(t, r.TaskID, completions[0].task.TaskID)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

// No task credential after restart: no issue transition; PAT completion + transcript notice.
func TestReconcile_FinalizingIssueDoesNotTransition(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusFinalizing
		rr.FinalText = "done"
		rr.IssueRevision = "7"
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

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

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

// A durably finalizing run's completion can be a replay: the previous process
// completed the task but died before the done-mark committed. When Multica
// definitively refuses the replay (the task is already terminal server-side),
// the run is finished, not reported as a failure, and the restart notice is
// skipped — the original process did advance the issue.
func TestReconcile_FinalizingIssueCompletionRefusedMarksDone(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusFinalizing
		rr.FinalText = "done"
		rr.IssueRevision = "7"
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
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
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := squadTask()

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusFinalizing
		rr.FinalText = "OUTCOME: action\nREASON: delegate\nDo the work"
		rr.IssueRevision = "7"
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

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

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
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
			sub := newRecSubstrate()
			orch := h.orchestrator(sub)
			task := issueTask()
			task.RepoURL = ""
			task.Branch = ""

			r := seedRun(t, h, task, "fp", "sess-1")
			r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
				rr.Deadline = time.Now().UTC().Add(tc.deadline)
				return nil
			})
			require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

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
			sub := newRecSubstrate()
			orch := h.orchestrator(sub)
			task := issueTask()
			task.RepoURL = ""
			task.Branch = ""

			r := seedRun(t, h, task, "fp", tc.sessionID)
			r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
				rr.Status = statusStreaming
				return nil
			})
			require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
			h.prov.attachErr = tc.attachErr

			err := orch.Reconcile(context.Background())
			require.Error(t, err)

			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusFailed, got.Status)

			st, err := sub.ActorState(context.Background(), r.ActorName)
			require.NoError(t, err)
			require.Equal(t, "SUSPENDED", st.State)

			require.Len(t, h.mc.transcriptSnapshot(), 1, "the failure is reported once")
		})
	}
}

// TestReconcile_StreamingAttachTransientRecovers pins design §4.3 for the
// restart sweep: one transient router 503 during the parked-resume window must
// not terminally fail a perfectly recoverable streaming run.
func TestReconcile_StreamingAttachTransientRecovers(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
	h.prov.attachErrs = []error{errors.New("router returned HTTP 503")}
	h.prov.sess.events = []provider.Event{
		msg("2", "resumed work"),
		turnEnd("3"),
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	start, attach := h.prov.counts()
	require.Equal(t, 2, attach)
	require.Equal(t, 0, start)
}

// Live-only recovery: a turn settled while down can't replay; WaitIdle routes to history-based finalization via the PAT path.
func TestReconcile_StreamingEndedWhileAway(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.EventCursor = "1"
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	// The turn settled while the bridge was down: the session is idle and the
	// history holds the assistant text produced after the prompt.
	h.prov.sess.waitIdle = true
	h.prov.sess.history = []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "do the work"},
		{ID: "msg_a1", Role: "assistant", Text: "recovered turn text"},
	}

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1, "the recovered turn completes through the PAT")
	require.Equal(t, "recovered turn text", completions[0].output)
	// Only the restart notice: a volatile stream replays nothing; the issue write needs the lost credential.
	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "task-1:restart-issue-notice", posts[0].msg.IdempotencyKey)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, "recovered turn text", got.FinalText)
}

// No assistant text: fail through the PAT so it's visible.
func TestReconcile_StreamingEndedWhileAwayNoOutput(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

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
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.recoveredTurnWait = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	h.prov.sess.waitIdle = true
	h.mc.taskStatus = "cancelled"

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status, "remote cancellation wins over history reconstruction")
	require.NotContains(t, sub.callSnapshot(), "CompleteTask")
}

// TestReconcile_SubmittingHistoryMatchResumes: an exact history match confirms
// the ambiguous submission; the run continues streaming instead of resending.
func TestReconcile_SubmittingHistoryMatchResumes(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{
			PendingID: "pending-1",
			Text:      "do the work",
			SentAt:    time.Now().UTC(),
		}
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	// The submission is present in history; the resumed stream carries the turn
	// terminal only.
	h.prov.sess.history = []provider.Message{{ID: "m1", Role: "user", Text: "do the work"}}
	h.prov.sess.events = []provider.Event{turnEnd("5")}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Zero(t, h.prov.sess.promptCount(), "a confirmed submission must never be resent")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Nil(t, got.PendingSubmit)
}

// A young pending submission with no history match must expire in the window, not sit submitting forever.
func TestReconcile_SubmittingHistoryMissExpires(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	// A short window bounds the search; no wall-clock sleep is needed.
	orch.submitWindow = 500 * time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{
			PendingID: "pending-1",
			Text:      "do the work",
			SentAt:    time.Now().UTC(),
		}
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))

	require.Error(t, orch.Reconcile(context.Background()))

	require.Zero(t, h.prov.sess.promptCount(), "a pending submission must never be resent")
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Nil(t, got.PendingSubmit)
	require.Len(t, h.mc.failedSnapshot(), 1, "the failure is reported with the PAT")

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

// Teardown may not have run before the crash; still abort + suspend, never delete.
func TestReconcile_CancelledRunSwept(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusCancelled
		rr.EventCursor = "1"
		return nil
	})
	require.NoError(t, sub.Client.CreateActor(context.Background(), r.ActorName, "tmpl-a"))
	h.prov.sess.events = []provider.Event{turnEnd("2")}

	require.NoError(t, orch.Reconcile(context.Background()))

	require.Equal(t, 1, h.prov.sess.abortCount(), "a cancelled run's provider turn is aborted")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
}

// Both runs are processed; the errors are joined.
func TestReconcile_ContinuesAfterRunFailure(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	first := issueTask()
	first.RepoURL = ""
	first.Branch = ""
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

func TestCancelRun_SuspendsNotDeletes(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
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

	require.Equal(t, 1, h.prov.sess.abortCount(), "the provider turn is aborted")
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
}

func TestCancelRun_TerminalStatusNotClobbered(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusDone
		return nil
	})

	require.NoError(t, orch.cancelRun(context.Background(), r.ID))
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Zero(t, h.prov.sess.abortCount())
}

// Teardown error is returned, but the actor is still suspended best-effort.
func TestCancelRun_AttachFailureStillSuspends(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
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
	h.prov.attachErr = errors.New("session gone")

	require.Error(t, orch.cancelRun(context.Background(), r.ID))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

// Abort error is reported; the actor is still suspended.
func TestCancelRun_AbortFailureStillSuspends(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.cancelWait = time.Millisecond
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
	h.prov.sess.abortErr = errors.New("abort failed")

	require.Error(t, orch.cancelRun(context.Background(), r.ID))

	require.Equal(t, 1, h.prov.sess.abortCount())
	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)

	st, err := sub.ActorState(context.Background(), r.ActorName)
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
	require.NotContains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
}

func TestHandleCrash_RevertAndRetryOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	base.State[r.ActorName] = "CRASHED"
	h.prov.sess.events = []provider.Event{msg("1", "after crash"), turnEnd("2")}

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NoError(t, orch.handleCrash(context.Background(), &r))

	calls := sub.callSnapshot()
	require.GreaterOrEqual(t, len(calls), 3)
	require.Equal(t, []string{"ActorState", "RevertActor", "ResumeActor"}, calls[:3])

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, 1, got.CrashRetries)

	require.Empty(t, h.mc.statusSnapshot(), "a crash retry has no task credential for an issue write")
	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "after crash", completions[0].output)

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Equal(t, expectedTaskPrompt(h.cfg, task), prompts[0])
}

// Same retry via Reconcile: sanitized payload, PAT completion, no issue write.
func TestReconcile_CrashRetryIssueWithoutCredential(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	base.State[r.ActorName] = "CRASHED"
	h.prov.sess.events = []provider.Event{msg("1", "after crash"), turnEnd("2")}

	require.NoError(t, orch.Reconcile(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, 1, got.CrashRetries)

	require.Empty(t, h.mc.statusSnapshot())
	require.Len(t, h.mc.completionSnapshot(), 1)
	require.Equal(t, 1, h.prov.sess.promptCount(), "the retried turn is submitted exactly once")
}

func TestHandleCrash_SecondCrashFailsRun(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.CrashRetries = 1
		return nil
	})
	base.State[r.ActorName] = "CRASHED"

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Error(t, orch.handleCrash(context.Background(), &r))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Equal(t, 2, got.CrashRetries)
	require.Zero(t, h.prov.sess.promptCount(), "a second crash must not retry the turn")
	calls := sub.callSnapshot()
	require.GreaterOrEqual(t, len(calls), 3)
	require.Equal(t, []string{"ActorState", "RevertActor", "ResumeActor"}, calls[:3])
}

func TestHandleCrash_RetryStartsFreshSessionWhenAttachFails(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	task := issueTask() // repo present -> the fresh session is bootstrapped

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		// A cursor from the crashed session must not survive the fresh
		// session: numbering restarts, so a stale cursor would skip the
		// retry's events as replay and hang the run to its deadline.
		rr.EventCursor = "42"
		rr.Deadline = time.Now().UTC().Add(10 * time.Second)
		return nil
	})
	base.State[r.ActorName] = "CRASHED"
	h.prov.attachErr = errors.New("session gone")
	h.prov.sess.eventScripts = [][]provider.Event{
		{turnEnd("6")}, // bootstrap drain
		{msg("7", "retried"), turnEnd("8")},
	}

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NoError(t, orch.handleCrash(context.Background(), &r))

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	require.Equal(t, expectedTaskPrompt(h.cfg, task), prompts[1])

	// The retry subscribed from the fresh session's start (bootstrap drain)
	// and then from the fresh session's own bootstrap terminal ("6") — never
	// from the crashed session's stale cursor "42".
	require.Equal(t, []string{"", "6"}, h.prov.sess.sinceIDs,
		"a fresh provider session must stream from the new numbering, not the old cursor")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.True(t, got.BootstrapDone)
	// The retried turn's events were not skipped: the final text came through.
	require.Contains(t, h.mc.completionSnapshot()[0].output, "retried")
	require.Equal(t, "8", got.EventCursor)
}

// TestHandleCrash_RetryBootstrapInterruptedIsNotFailed: a crash retry whose
// bootstrap clone turn is interrupted by a remote cancellation must propagate
// the sentinel, not fail the run (which would double-report and re-suspend).
func TestHandleCrash_RetryBootstrapInterruptedIsNotFailed(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.taskStatusInterval = 5 * time.Millisecond
	task := issueTask() // repo present -> the fresh session is bootstrapped

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	base.State[r.ActorName] = "CRASHED"
	h.prov.attachErr = errors.New("session gone")
	h.prov.sess.eventScripts = [][]provider.Event{
		{{ID: "6", Kind: provider.EventError, Text: "shutdown", Cancelled: true}},
	}
	h.mc.setTaskStatus("cancelled")

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	err = orch.handleCrash(context.Background(), &r)
	require.ErrorIs(t, err, errRunCancelled)
	require.True(t, isRemoteTermination(err))

	require.Empty(t, h.mc.failedSnapshot(), "an interrupted bootstrap is never reported as failed")
	require.Len(t, h.mc.cancelAckSnapshot(), 1)

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusCancelled, got.Status)
	require.False(t, got.BootstrapDone)
}

// TestHandleCrash_RetriesTransientStartErrors: the crash retry's fresh session
// start retries transient provider errors (design §4.3) instead of terminally
// failing a recoverable run on the first blip.
func TestHandleCrash_RetriesTransientStartErrors(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	base.State[r.ActorName] = "CRASHED"
	h.prov.attachErr = errors.New("session gone")
	h.prov.startErrs = []error{errors.New("provider warming up")}
	h.prov.sess.events = []provider.Event{msg("1", "after crash"), turnEnd("2")}

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NoError(t, orch.handleCrash(context.Background(), &r),
		"a transient start error must be retried, not fail the run")
	require.Equal(t, 2, h.prov.startCalls, "the transient error consumed exactly one retry")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, 1, got.CrashRetries)
}

// TestHandleCrash_ResumeRetriesPoolSaturation: resuming the reverted crashed
// actor waits out a temporarily full worker pool (ResourceExhausted), matching
// the ensureActor path, instead of failing crash recovery on the first blip.
func TestHandleCrash_ResumeRetriesPoolSaturation(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.actorSettleInterval = time.Millisecond
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	r := seedRun(t, h, task, "fp", "sess-1")
	r = updateRun(t, h, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Payload = sanitizedPayload(t, task)
		return nil
	})
	base.State[r.ActorName] = "CRASHED"

	exhausted := struct {
		mu    sync.Mutex
		fired bool
	}{}
	sub.Client = resumeOnceExhausted{Client: base, once: &exhausted}
	h.prov.sess.events = []provider.Event{msg("1", "after crash"), turnEnd("2")}

	r, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.NoError(t, orch.handleCrash(context.Background(), &r),
		"a temporarily full pool must be retried, not fail crash recovery")
	require.True(t, exhausted.fired, "the exhausted resume must have been attempted once")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Equal(t, 1, got.CrashRetries)
}

func TestTTLReaperDeletesStaleActor(t *testing.T) {
	cfg := testConfig()
	cfg.Substrate.ActorTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecSubstrate()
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

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")

	require.Contains(t, futureCutoff(), "live-actor", "an actor with an in-flight run must be skipped")
}

func TestTTLReaperDeletesTokenSecret(t *testing.T) {
	cfg := testConfig()
	cfg.Substrate.ActorTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	now := time.Now().UTC()
	require.NoError(t, h.store.TouchActor(context.Background(), "stale-actor", now.Add(-8*24*time.Hour)))

	require.NoError(t, orch.reapStaleActors(context.Background()))

	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")
	want := substrate.TaskTokenCredentialRef(h.cfg.Substrate.CredentialNamespace, "stale-actor")
	require.Equal(t, []secretDelete{{namespace: want.Namespace, name: want.Secret}}, h.creds.deleteSnapshot())
}

// A cancelled run is not in flight, so its actor is stale-reapable.
func TestTTLReaper_ReapsCancelledRunActor(t *testing.T) {
	cfg := testConfig()
	cfg.Substrate.ActorTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecSubstrate()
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

	require.NoError(t, orch.reapStaleActors(context.Background()))

	future := now.Add(time.Hour)
	stale, err := h.store.StaleActors(context.Background(), future)
	require.NoError(t, err)
	require.NotContains(t, stale, "cancelled-actor", "a cancelled run must not keep its actor alive")
	require.Contains(t, strings.Join(sub.callSnapshot(), ","), "DeleteActor")

	stale, err = h.store.StaleActors(context.Background(), future)
	require.NoError(t, err)
	require.Contains(t, stale, "streaming-actor", "an in-flight run still owns its actor")
}
