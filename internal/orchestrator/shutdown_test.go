package orchestrator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
	"github.com/fayusohenson/multica-substrate/internal/substrate/substratetest"
)

// Records suspensions; injects per-actor failures.
type shutdownSubstrate struct {
	substrate.Client
	mu         sync.Mutex
	suspended  []string
	suspendErr map[string]error
	stateErr   map[string]error
}

func newShutdownSubstrate() *shutdownSubstrate {
	return &shutdownSubstrate{
		Client:     substratetest.New(),
		suspendErr: map[string]error{},
		stateErr:   map[string]error{},
	}
}

func (s *shutdownSubstrate) SuspendActor(ctx context.Context, name string, synchronous bool) error {
	s.mu.Lock()
	s.suspended = append(s.suspended, name)
	err := s.suspendErr[name]
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.Client.SuspendActor(ctx, name, synchronous)
}

func (s *shutdownSubstrate) ActorState(ctx context.Context, name string) (substrate.ActorState, error) {
	s.mu.Lock()
	err := s.stateErr[name]
	s.mu.Unlock()
	if err != nil {
		return substrate.ActorState{}, err
	}
	return s.Client.ActorState(ctx, name)
}

func (s *shutdownSubstrate) suspendedSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.suspended...)
}

// Fixtures: idle (running, no run), asleep (already SUSPENDED), busy (in-flight run); ghost has activity but no actor (NOTFOUND skip).
func seedSuspendActors(t *testing.T, h *harness, sub *shutdownSubstrate) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()

	for _, name := range []string{"idle-actor", "asleep-actor", "busy-actor", "ghost-actor"} {
		require.NoError(t, h.store.TouchActor(ctx, name, now))
	}

	require.NoError(t, sub.CreateActor(ctx, "idle-actor", "tmpl-a"))
	_, err := sub.ResumeActor(ctx, "idle-actor")
	require.NoError(t, err)

	// CreateActor starts SUSPENDED, which is exactly the already-idle case.
	require.NoError(t, sub.CreateActor(ctx, "asleep-actor", "tmpl-a"))

	require.NoError(t, sub.CreateActor(ctx, "busy-actor", "tmpl-a"))
	_, err = sub.ResumeActor(ctx, "busy-actor")
	require.NoError(t, err)

	require.NoError(t, h.store.CreateRun(ctx, journal.Run{
		ID:          "run-busy",
		TaskID:      "task-busy",
		Kind:        "chat",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		Profile:     "default",
		ActorName:   "busy-actor",
		Payload:     []byte("{}"),
		Deadline:    now.Add(time.Hour),
		Status:      statusStreaming,
	}))
}

func TestSuspendIdleActors_SuspendsOnlyIdleActors(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownSubstrate()
	orch := h.orchestrator(sub)
	seedSuspendActors(t, h, sub)

	require.NoError(t, orch.SuspendIdleActors(context.Background()))
	require.Equal(t, []string{"idle-actor"}, sub.suspendedSnapshot())

	ctx := context.Background()
	idle, err := sub.ActorState(ctx, "idle-actor")
	require.NoError(t, err)
	require.Equal(t, actorSuspended, idle.State)

	asleep, err := sub.ActorState(ctx, "asleep-actor")
	require.NoError(t, err)
	require.Equal(t, actorSuspended, asleep.State)

	busy, err := sub.ActorState(ctx, "busy-actor")
	require.NoError(t, err)
	require.Equal(t, actorRunning, busy.State, "an actor with an in-flight run is never suspended")
}

func TestSuspendIdleActors_JoinsSuspendFailure(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownSubstrate()
	orch := h.orchestrator(sub)
	seedSuspendActors(t, h, sub)

	boom := errors.New("suspend unavailable")
	sub.suspendErr["idle-actor"] = boom

	err := orch.SuspendIdleActors(context.Background())
	require.ErrorIs(t, err, boom)
	require.Equal(t, []string{"idle-actor"}, sub.suspendedSnapshot(),
		"only the idle actor is attempted, and its failure is reported")
}

func TestSuspendIdleActors_StateFailureStillSuspendsBestEffort(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownSubstrate()
	orch := h.orchestrator(sub)
	seedSuspendActors(t, h, sub)

	boom := errors.New("actor state unavailable")
	sub.stateErr["idle-actor"] = boom

	err := orch.SuspendIdleActors(context.Background())
	require.ErrorIs(t, err, boom)
	require.Equal(t, []string{"idle-actor"}, sub.suspendedSnapshot(),
		"an unreadable state is reported but the actor is still suspended best-effort")
}

// Fails RunsByStatus to make the abort-before-suspend contract observable.
type runsByStatusFailStore struct {
	journal.Store
	err error
}

func (s runsByStatusFailStore) RunsByStatus(context.Context, ...journal.RunStatus) ([]journal.Run, error) {
	return nil, s.err
}

func TestSuspendIdleActors_AbortsWhenInFlightQueryFails(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newShutdownSubstrate()
	seedSuspendActors(t, h, sub)

	boom := errors.New("journal unavailable")
	orch := New(Deps{
		Store:     runsByStatusFailStore{Store: h.store, err: boom},
		Substrate: sub,
		Cfg:       h.cfg,
	})

	err := orch.SuspendIdleActors(context.Background())
	require.ErrorIs(t, err, boom)
	require.Empty(t, sub.suspendedSnapshot(), "no actor is suspended after a failed in-flight read")
}
