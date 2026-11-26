package orchestrator

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	v1 "github.com/google/ax/pkg/apis/v1alpha1"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

func quickCreateTask() multicaclient.Task {
	return multicaclient.Task{
		Kind:              multicaclient.KindQuickCreate,
		TaskID:            "task-qc",
		RunID:             "run-qc",
		WorkspaceID:       "ws-1",
		AgentID:           "agent-1",
		RuntimeID:         "rt-test",
		QuickCreatePrompt: "login button is broken",
		Repos:             []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:         "mat_supersecret",
	}
}

// A quick-create run has no issue: it never hydrates or transitions one, skips
// the clone, and completes with the agent's Created line.
func TestHandleTask_QuickCreate(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := quickCreateTask()
	h.prov.sess.events = []provider.Event{msg("1", "Created MUL-9: Fix the login button"), turnEndText("2", "Created MUL-9: Fix the login button")}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Zero(t, h.mc.hydrateCount())
	require.Empty(t, h.mc.statusSnapshot())
	require.Zero(t, h.mc.postCommentAttempts())
	require.Zero(t, h.mc.evaluationAttempts())

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1, "no bootstrap clone")
	require.Contains(t, prompts[0], "MULTICA_QUICK_CREATE_TASK_ID='task-qc' MULTICA_QUICK_CREATE_DEFAULT_ASSIGNEE_TYPE=agent "+
		"MULTICA_QUICK_CREATE_DEFAULT_ASSIGNEE_ID='agent-1' MULTICA_WORKSPACE_ID='ws-1' multica issue create")
	require.Contains(t, prompts[0], "Do not retry")

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "Created MUL-9: Fix the login button", completions[0].output)

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Equal(t, journal.RunKind(journal.RunKindQuickCreate), r.Kind)
	require.Equal(t, taskName(task), r.ActorName)
	require.True(t, strings.HasPrefix(r.ActorName, "multica-"+testRuntimeKey+"-quick-create-"), r.ActorName)
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
}

// A finalizing quick-create run is completed with its durable text after a
// restart; the server, not the bridge, resolves the created issue.
func TestReconcile_FinalizingQuickCreateCompletes(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := quickCreateTask()

	r := leftoverRun(t, h, sub, task, func(rr *journal.Run) {
		rr.Status = statusFinalizing
		rr.FinalText = "Created MUL-9: Fix the login button"
	})

	require.NoError(t, orch.Reconcile(context.Background()))

	completions := h.mc.completionSnapshot()
	require.Len(t, completions, 1)
	require.Equal(t, "Created MUL-9: Fix the login button", completions[0].output)
	require.Equal(t, r.TaskID, completions[0].task.TaskID)
	require.Empty(t, h.mc.transcriptSnapshot(), "no issue restart notice")

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
}

// A re-delivered quick-create or autopilot task never resumes the prior run's
// task state.
func TestEnsureTask_PerRunKindsAlwaysFresh(t *testing.T) {
	for _, task := range []multicaclient.Task{quickCreateTask(), autopilotTask()} {
		t.Run(task.Kind, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			prior := task
			prior.RunID += "-0"
			fp, _, _ := h.runFingerprintFor(t, orch, "default", prior)
			seedRun(t, h, prior, fp, "sess-old")
			seedTask(t, sub, h.cfg, taskName(prior))

			require.NoError(t, orch.HandleTask(context.Background(), task))
			require.Equal(t, append(slices.Clone(recreateCalls), "SuspendTask"), sub.callSnapshot(),
				"per-run tasks are recreated even with a matching fingerprint")
		})
	}
}
