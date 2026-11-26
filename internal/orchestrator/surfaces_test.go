package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

type touchCountingStore struct {
	journal.Store
	mu      sync.Mutex
	touches int
}

func (s *touchCountingStore) TouchActor(ctx context.Context, actorName string, at time.Time) error {
	s.mu.Lock()
	s.touches++
	s.mu.Unlock()
	return s.Store.TouchActor(ctx, actorName, at)
}

func (s *touchCountingStore) touchCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.touches
}

func conflictError() error {
	return &multicaclient.APIError{Status: http.StatusConflict, Method: http.MethodPut, Path: "/api/issues/issue-1"}
}

func issueSurfaceTask(status string) multicaclient.Task {
	return multicaclient.Task{
		Kind:        "issue",
		TaskID:      "task-1",
		RunID:       "run-1",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		RuntimeID:   "rt-test",
		IssueID:     "issue-1",
		IssueStatus: status,
		AuthToken:   "mat_supersecret",
	}
}

func autopilotTask() multicaclient.Task {
	return multicaclient.Task{
		Kind:           multicaclient.KindAutopilot,
		TaskID:         "task-ap",
		RunID:          "run-ap",
		WorkspaceID:    "ws-1",
		AgentID:        "agent-1",
		RuntimeID:      "rt-test",
		AutopilotRunID: "ar-1",
		AutopilotTitle: "Nightly triage",
		Repos:          []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:      "mat_supersecret",
	}
}

func docTask() multicaclient.Task {
	return multicaclient.Task{
		Kind:        multicaclient.KindDoc,
		TaskID:      "task-doc",
		RunID:       "run-doc",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		RuntimeID:   "rt-test",
		DocID:       "doc-1",
		DocThreadID: "thread-1",
		Repos:       []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:   "mat_supersecret",
	}
}

// An autopilot run has no issue: it never hydrates or transitions one, clones
// the repositories and completes with the agent's answer.
func TestHandleTask_AutopilotTouchesNoIssue(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := autopilotTask()
	h.prov.sess.eventScripts = [][]provider.Event{{turnEnd("1")}, {msg("2", "triaged"), turnEndText("3", "triaged")}}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Zero(t, h.mc.hydrateCount())
	require.Empty(t, h.mc.statusSnapshot())
	require.Zero(t, h.mc.postCommentAttempts())
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	require.Equal(t, expectedTaskPrompt(h.cfg, task), prompts[1])
	require.Contains(t, prompts[1], "Autopilot run ID: ar-1")

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "triaged", completions[0].output)
	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, journal.RunKind(journal.RunKindAutopilot), r.Kind)
}

func squadTask() multicaclient.Task {
	return multicaclient.Task{
		Kind:            "squad",
		TaskID:          "task-squad",
		RunID:           "run-squad",
		WorkspaceID:     "ws-1",
		AgentID:         "agent-leader",
		RuntimeID:       "rt-test",
		IssueID:         "issue-squad",
		IssueIdentifier: "MUL-7",
		IsLeaderTask:    true,
		AuthToken:       "mat_supersecret",
	}
}

func chatTask() multicaclient.Task {
	return multicaclient.Task{
		Kind:          "chat",
		TaskID:        "task-chat",
		RunID:         "run-chat",
		WorkspaceID:   "ws-1",
		AgentID:       "agent-1",
		RuntimeID:     "rt-test",
		ChatSessionID: "chat-1",
		ChatMessage:   "hello",
		AuthToken:     "mat_supersecret",
	}
}

func TestIssueTransitions(t *testing.T) {
	const revision = "7"

	cases := []struct {
		name         string
		start        bool
		status       string
		revision     string
		clientErr    error
		wantStatus   string
		wantRevision string
		wantErr      bool
	}{
		{
			name: "start todo", start: true, status: "todo", revision: revision,
			wantStatus: "in_progress", wantRevision: revision,
		},
		{
			name: "start backlog", start: true, status: "backlog", revision: revision,
			wantStatus: "in_progress", wantRevision: revision,
		},
		{
			name: "start in progress", start: true, status: "in_progress", revision: revision,
		},
		{
			name: "start custom column untouched", start: true, status: "qa-review", revision: revision,
		},
		{
			name: "start revision conflict is success", start: true, status: "todo", revision: revision,
			clientErr:  conflictError(),
			wantStatus: "in_progress", wantRevision: revision,
		},
		{
			name: "start transition without revision marker fails", start: true, status: "todo",
			clientErr:  multicaclient.ErrRevisionMarkerRequired,
			wantStatus: "in_progress", wantErr: true,
		},
		{
			name:       "final moves to in review",
			revision:   revision,
			wantStatus: "in_review", wantRevision: revision,
		},
		{
			name:       "final revision conflict is non-fatal",
			revision:   revision,
			clientErr:  conflictError(),
			wantStatus: "in_review", wantRevision: revision,
		},
		{
			name: "final without revision marker does not transition",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			orch := h.orchestrator(newRecAX())
			h.mc.setStatusErr = tc.clientErr

			task := issueSurfaceTask(tc.status)
			r := &journal.Run{ID: "run-1", TaskID: "task-1", Kind: "issue", IssueRevision: tc.revision}

			var err error
			if tc.start {
				err = orch.onStart(context.Background(), r, task)
			} else {
				err = orch.onFinalize(context.Background(), r, task, "")
			}
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			calls := h.mc.statusSnapshot()
			if tc.wantStatus == "" {
				require.Empty(t, calls, "no status transition expected")
				return
			}
			require.Len(t, calls, 1)
			require.Equal(t, tc.wantStatus, calls[0].status)
			require.Equal(t, tc.wantRevision, calls[0].revision)
		})
	}
}

func TestChatRun_NoIssueTransitions(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := chatTask()

	h.prov.sess.events = []provider.Event{msg("1", "hello back"), turnEndText("2", "hello back")}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)

	require.Empty(t, h.mc.statusSnapshot(), "chat turns never transition issues")
	require.Empty(t, h.mc.commentSnapshot(), "chat turns never post comments")
	require.Empty(t, h.mc.evaluationSnapshot(), "chat turns never record evaluations")
	require.Zero(t, h.mc.hydrateCount(), "chat turns do not hydrate an issue")

	require.Len(t, h.mc.completionSnapshot(), 1, "chat turns still report completion")
}

func TestParseLeaderTurn(t *testing.T) {
	cases := []struct {
		name           string
		text           string
		wantOutcome    string
		wantReason     string
		wantDelegation string
		wantErrSubstr  string
	}{
		{
			name:           "formatted action",
			text:           "OUTCOME: action\nREASON: Bob owns the API\n[@Bob](mention://agent/bob) please fix the handler.",
			wantOutcome:    "action",
			wantReason:     "Bob owns the API",
			wantDelegation: "[@Bob](mention://agent/bob) please fix the handler.",
		},
		{
			name:           "case-insensitive labels and value",
			text:           "outcome: ACTION\nreason: Bob owns the API\n[@Bob](mention://agent/bob) please fix the handler.",
			wantOutcome:    "action",
			wantReason:     "Bob owns the API",
			wantDelegation: "[@Bob](mention://agent/bob) please fix the handler.",
		},
		{
			name:           "bold labels and no_action drops the comment",
			text:           "**OUTCOME:** no_action\n**REASON:** progress update only\nNothing to do.",
			wantOutcome:    "no_action",
			wantReason:     "progress update only",
			wantDelegation: "",
		},
		{
			name:           "later REASON line stays in the comment",
			text:           "OUTCOME: action\nREASON: Bob owns the API\nDelegating now.\nREASON: this line must not win",
			wantOutcome:    "action",
			wantReason:     "Bob owns the API",
			wantDelegation: "Delegating now.\nREASON: this line must not win",
		},
		{
			name:           "missing OUTCOME treats the whole text as an action",
			text:           "I delegated this to Bob.\n[@Bob](mention://agent/bob) take it.",
			wantOutcome:    "action",
			wantDelegation: "I delegated this to Bob.\n[@Bob](mention://agent/bob) take it.",
		},
		{
			name:           "failed with reason",
			text:           "OUTCOME: failed\nREASON: no eligible member\nNobody can take this.",
			wantOutcome:    "failed",
			wantReason:     "no eligible member",
			wantDelegation: "Nobody can take this.",
		},
		{
			name:          "action without a comment",
			text:          "OUTCOME: action\nREASON: Bob owns the API",
			wantOutcome:   "action",
			wantReason:    "Bob owns the API",
			wantErrSubstr: "delegation comment",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eval, delegation, err := parseLeaderTurn(tc.text)
			if tc.wantErrSubstr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.wantErrSubstr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantOutcome, eval.Outcome)
			require.Equal(t, tc.wantReason, eval.Reason)
			require.Equal(t, tc.wantDelegation, delegation)
		})
	}
}

func TestSquadLeader_BlockedDelegation(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := squadTask()
	task.TriggerCommentID = "comment-1"

	h.mc.postCommentOutcomes = []multicaclient.TriggerOutcome{{
		TargetType: "agent", TargetID: "agent-bob", Status: "blocked", ReasonCode: "agent_paused",
	}}
	h.prov.sess.events = []provider.Event{
		msg("1", "OUTCOME: action"),
		msg("2", "REASON: handing off"),
		msg("3", "[@Bob](mention://agent/agent-bob) please take this."),
		turnEndText("4", "OUTCOME: action\nREASON: handing off\n[@Bob](mention://agent/agent-bob) please take this."),
	}

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "agent-bob")
	require.Contains(t, err.Error(), "agent_paused")
	require.Contains(t, err.Error(), "do not repeat the delegation")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)

	comments := h.mc.commentSnapshot()
	require.Len(t, comments, 1, "the delegation comment is posted before the failure is reported")
	require.Contains(t, comments[0].body, "please take this")
	require.Equal(t, "comment-1", comments[0].task.TriggerCommentID)

	evals := h.mc.evaluationSnapshot()
	require.Len(t, evals, 1)
	require.Equal(t, "failed", evals[0].Outcome)
	require.Contains(t, evals[0].Reason, "agent-bob")
	require.Contains(t, evals[0].Reason, "agent_paused")
	require.Contains(t, evals[0].Reason, "Bob [agent-bob]", "the mention label is used when the delegation links the target")

	require.Empty(t, h.mc.statusSnapshot(), "a squad leader never changes the issue status")
}

func TestSquadLeader_Delivers(t *testing.T) {
	cases := []struct {
		name        string
		events      []provider.Event
		wantComment string
		wantOutcome string
		wantReason  string
	}{
		{
			name: "action posts the delegation and records the evaluation",
			events: []provider.Event{
				msg("1", "OUTCOME: action"),
				msg("2", "REASON: Bob owns the API"),
				msg("3", "[@Bob](mention://agent/bob) please fix the handler."),
				turnEndText("4", "OUTCOME: action\nREASON: Bob owns the API\n[@Bob](mention://agent/bob) please fix the handler."),
			},
			wantComment: "[@Bob](mention://agent/bob) please fix the handler.",
			wantOutcome: "action",
			wantReason:  "Bob owns the API",
		},
		{
			name: "no_action records the evaluation without a comment",
			events: []provider.Event{
				msg("1", "OUTCOME: no_action"),
				msg("2", "REASON: progress update only"),
				msg("3", "Nothing to do."),
				turnEndText("4", "OUTCOME: no_action\nREASON: progress update only\nNothing to do."),
			},
			wantOutcome: "no_action",
			wantReason:  "progress update only",
		},
		{
			name:        "a missing REASON gets the bridge default",
			events:      []provider.Event{msg("1", "OUTCOME: no_action"), turnEndText("2", "OUTCOME: no_action")},
			wantOutcome: "no_action",
			wantReason:  "Recorded by the multica-ax bridge (no_action)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			orch := h.orchestrator(newRecAX())
			task := squadTask()
			h.prov.sess.events = tc.events

			require.NoError(t, orch.HandleTask(context.Background(), task))

			r, err := h.store.Run(context.Background(), task.RunID)
			require.NoError(t, err)
			require.Equal(t, statusDone, r.Status)

			comments := h.mc.commentSnapshot()
			if tc.wantComment == "" {
				require.Empty(t, comments)
			} else {
				require.Len(t, comments, 1)
				require.Equal(t, tc.wantComment, comments[0].body)
			}
			evals := h.mc.evaluationSnapshot()
			require.Len(t, evals, 1)
			require.Equal(t, tc.wantOutcome, evals[0].Outcome)
			require.Equal(t, tc.wantReason, evals[0].Reason)
			require.Len(t, h.mc.completionSnapshot(), 1)
			require.Empty(t, h.mc.statusSnapshot(), "a squad leader never changes the issue status")
		})
	}
}

func TestSquadLeader_RequiresIssue(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := squadTask()
	task.IssueID = ""

	h.prov.sess.events = []provider.Event{
		msg("1", "OUTCOME: no_action"),
		turnEndText("2", "OUTCOME: no_action"),
	}

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "issue")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	require.Empty(t, h.mc.completionSnapshot(), "completion is not reported after a surface failure")
}

func TestIssueRun_CompletesWithFinalText(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil

	h.prov.sess.events = []provider.Event{
		msg("1", "the final answer"),
		turnEndText("2", "the final answer"),
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "the final answer", completions[0].output)
}

func TestIssueRun_HydratesBeforeJournal(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.IssueRevision = ""
	task.IssueStatus = ""

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, 1, h.mc.hydrateCount())
	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, "7", r.IssueRevision, "the hydrated revision is durable in the run")

	calls := h.mc.statusSnapshot()
	require.NotEmpty(t, calls, "the hydrated in_progress issue still moves to in_review")
	require.Equal(t, "in_review", calls[len(calls)-1].status)
	require.Equal(t, "7", calls[len(calls)-1].revision)
}

func TestIssueRun_HydrateFailureFailsBeforeJournal(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	h.mc.hydrateErr = &multicaclient.APIError{
		Status: http.StatusNotFound, Method: http.MethodGet, Path: "/api/issues/issue-1",
	}

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)

	_, err = h.store.Run(context.Background(), task.RunID)
	require.Error(t, err, "no run record is written when hydration fails")

	require.Empty(t, h.mc.statusSnapshot())
	require.Empty(t, h.mc.completionSnapshot())
}

func TestIssueRun_HydratedTodoMovesThroughStartAndReview(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil
	task.IssueRevision = ""
	task.IssueStatus = ""

	h.mc.hydrateStatus = "todo"
	h.mc.hydrateRevision = "7"
	h.prov.sess.events = []provider.Event{
		msg("1", "the streamed final answer"),
		turnEndText("2", "the streamed final answer"),
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	calls := h.mc.statusSnapshot()
	require.Len(t, calls, 2)
	require.Equal(t, "in_progress", calls[0].status, "start transition uses the hydrated status")
	require.Equal(t, "7", calls[0].revision, "start transition carries the hydrated revision")
	require.Equal(t, "in_review", calls[len(calls)-1].status)
	require.Equal(t, "7", calls[len(calls)-1].revision, "final transition carries the same revision")

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "the streamed final answer", completions[0].output)

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, "7", r.IssueRevision)
}

func TestIssueRun_StartTransitionFailureStopsBeforeTurn(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil

	h.mc.hydrateStatus = "todo"
	h.mc.setStatusErr = errors.New("status endpoint down")

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "in_progress")

	calls := h.mc.statusSnapshot()
	require.Len(t, calls, 1, "the pipeline must fail on the start transition")
	require.Equal(t, "in_progress", calls[0].status)
	require.Equal(t, "7", calls[0].revision)
	require.Zero(t, h.prov.sess.promptCount(), "no turn is submitted after a start failure")
	require.Zero(t, h.mc.completionAttempts(), "completion is never reported after a start failure")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
}

func TestFinalize_CompleteTaskFailureDoesNotMarkDone(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	store := &touchCountingStore{Store: h.store}
	orch := New(Deps{
		Store:       store,
		Multica:     h.mc,
		AX:          sub,
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
	task := issueTask()
	task.Repos = nil

	h.prov.sess.events = []provider.Event{
		msg("1", "the work is done"),
		turnEndText("2", "the work is done"),
	}
	h.mc.completeErr = errors.New("complete endpoint down")

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "complete task")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	require.Equal(t, 1, h.mc.completionAttempts(), "completion is attempted exactly once")
	require.Equal(t, 1, store.touchCount(), "only ensureTask's touch runs; finalize's done-path housekeeping must not")
}

func TestSquadLeader_CommentFailureFailsWithoutReplayOrEvaluation(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := squadTask()

	h.prov.sess.events = []provider.Event{
		msg("1", "OUTCOME: action"),
		msg("2", "REASON: handing off"),
		msg("3", "[@Bob](mention://agent/agent-bob) please take this."),
		turnEndText("4", "OUTCOME: action\nREASON: handing off\n[@Bob](mention://agent/agent-bob) please take this."),
	}
	h.mc.postCommentErr = errors.New("comment endpoint down")

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "post squad delegation")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)

	require.Equal(t, 1, h.mc.postCommentAttempts(), "a lost comment response must never be replayed")
	require.Zero(t, h.mc.evaluationAttempts(), "the evaluation is skipped when the comment failed")
	require.Zero(t, h.mc.completionAttempts())
}

func TestSquadLeader_EvaluationFailureFailsWithoutComment(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := squadTask()

	h.prov.sess.events = []provider.Event{
		msg("1", "OUTCOME: no_action"),
		msg("2", "REASON: progress update only"),
		turnEndText("3", "OUTCOME: no_action\nREASON: progress update only"),
	}
	h.mc.evaluationErr = errors.New("evaluation endpoint down")

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "record squad evaluation")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)

	require.Equal(t, 1, h.mc.evaluationAttempts(), "a lost evaluation response must never be replayed")
	require.Zero(t, h.mc.postCommentAttempts(), "no_action posts no comment")
	require.Zero(t, h.mc.completionAttempts())
}
