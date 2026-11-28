package orchestrator

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/google/ax/pkg/apis/v1alpha1"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/ax/axtest"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// shutdownAX records suspensions and injects per-task suspend failures.
type shutdownAX struct {
	ax.Client
	mu         sync.Mutex
	suspended  []string
	suspendErr map[string]error
}

func newShutdownAX() *shutdownAX {
	return &shutdownAX{
		Client:     axtest.New(),
		suspendErr: map[string]error{},
	}
}

func (s *shutdownAX) SuspendTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	s.mu.Lock()
	s.suspended = append(s.suspended, name)
	err := s.suspendErr[name]
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.Client.SuspendTask(ctx, atespace, name)
}

func (s *shutdownAX) suspendedSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.suspended)
}

// seedSuspendTasks seeds idle (working, no run), asleep (suspended), busy
// (in-flight run) and ghost (activity row but no task).
func seedSuspendTasks(t *testing.T, h *harness, sub *shutdownAX) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()

	for _, name := range []string{"idle-task", "asleep-task", "busy-task", "ghost-task"} {
		require.NoError(t, h.store.TouchActor(ctx, name, now))
	}

	seedTask(t, sub, h.cfg, "idle-task")
	_, err := sub.ResumeTask(ctx, h.cfg.AX.Atespace, "idle-task")
	require.NoError(t, err)

	// A freshly created fake task is already SUSPENDED.
	seedTask(t, sub, h.cfg, "asleep-task")

	seedTask(t, sub, h.cfg, "busy-task")
	_, err = sub.ResumeTask(ctx, h.cfg.AX.Atespace, "busy-task")
	require.NoError(t, err)

	require.NoError(t, h.store.CreateRun(ctx, journal.Run{
		ID:          "run-busy",
		Kind:        multicaclient.KindChat,
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		Profile:     "default",
		ActorName:   "busy-task",
		Deadline:    now.Add(time.Hour),
		Status:      statusStreaming,
	}))
}

// Every task without an in-flight run is suspended; an already-suspended or
// missing task is not an error.
func TestSuspendIdleTasks_SuspendsOnlyIdleTasks(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownAX()
	orch := h.orchestrator(sub)
	seedSuspendTasks(t, h, sub)

	require.NoError(t, orch.SuspendIdleTasks(context.Background()))
	require.ElementsMatch(t, []string{"idle-task", "asleep-task", "ghost-task"}, sub.suspendedSnapshot())
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, "idle-task"))
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, "asleep-task"))
	require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, "busy-task"))
}

func TestSuspendIdleTasks_JoinsSuspendFailure(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownAX()
	orch := h.orchestrator(sub)
	seedSuspendTasks(t, h, sub)

	boom := errors.New("suspend unavailable")
	sub.suspendErr["idle-task"] = boom

	err := orch.SuspendIdleTasks(context.Background())
	require.ErrorIs(t, err, boom)
	require.Contains(t, sub.suspendedSnapshot(), "idle-task")
}

type runsByStatusFailStore struct {
	journal.Store
	err error
}

func (s runsByStatusFailStore) RunsByStatus(context.Context, ...journal.RunStatus) ([]journal.Run, error) {
	return nil, s.err
}

func TestSuspendIdleTasks_AbortsWhenInFlightQueryFails(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownAX()
	seedSuspendTasks(t, h, sub)

	boom := errors.New("journal unavailable")
	orch := New(Deps{
		Store:       runsByStatusFailStore{Store: h.store, err: boom},
		AX:          sub,
		Credentials: h.creds,
		Cfg:         h.cfg,
	})

	err := orch.SuspendIdleTasks(context.Background())
	require.ErrorIs(t, err, boom)
	require.Empty(t, sub.suspendedSnapshot(), "no task is suspended after a failed in-flight read")
}
