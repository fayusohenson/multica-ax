//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1alpha1 "github.com/google/ax/pkg/apis/v1alpha1"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/agentserver/fixture"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
)

// crashGate wraps the journal and ax client of a bridge that is about to
// crash. After Crash, journal writes fail and task suspends are dropped, so the
// run keeps exactly the durable state it had at the crash point.
type crashGate struct {
	journal.Store
	ax.Client
	gate atomic.Bool
}

func (g *crashGate) Crash() { g.gate.Store(true) }

func (g *crashGate) CreateRun(ctx context.Context, r journal.Run) error {
	if g.gate.Load() {
		return errors.New("crashed process cannot write the journal")
	}
	return g.Store.CreateRun(ctx, r)
}

func (g *crashGate) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	if g.gate.Load() {
		return errors.New("crashed process cannot write the journal")
	}
	return g.Store.UpdateRun(ctx, id, fn)
}

func (g *crashGate) SuspendTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	if g.gate.Load() {
		return nil, nil
	}
	return g.Client.SuspendTask(ctx, atespace, name)
}

// turnHold lets the first durable event (the assistant reply) through and
// holds every later event until Release, so the run parks at cursor 1. After
// Release it is a pass-through, so the recovery pass can use the same
// agent.
type turnHold struct {
	release chan struct{}
	once    sync.Once
}

func newTurnHold() *turnHold { return &turnHold{release: make(chan struct{})} }

func (h *turnHold) Release() { h.once.Do(func() { close(h.release) }) }

func (h *turnHold) wrap(p orchestrator.Agent) orchestrator.Agent {
	return &holdAgent{Agent: p, hold: h}
}

type holdAgent struct {
	orchestrator.Agent
	hold *turnHold
}

func (p *holdAgent) Start(ctx context.Context, opts agentapi.CreateSessionRequest) (orchestrator.Session, error) {
	sess, err := p.Agent.Start(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &holdSession{Session: sess, hold: p.hold}, nil
}

func (p *holdAgent) Attach(ctx context.Context, sessionID string) (orchestrator.Session, error) {
	sess, err := p.Agent.Attach(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return &holdSession{Session: sess, hold: p.hold}, nil
}

type holdSession struct {
	orchestrator.Session
	hold *turnHold
}

func (s *holdSession) Events(ctx context.Context, sinceID string) (<-chan agentapi.Event, error) {
	inner, err := s.Session.Events(ctx, sinceID)
	if err != nil {
		return nil, err
	}
	out := make(chan agentapi.Event)
	go func() {
		defer close(out)
		for ev := range inner {
			if seq, err := strconv.ParseInt(ev.ID, 10, 64); err == nil && seq > 1 {
				select {
				case <-s.hold.release:
				case <-ctx.Done():
					return
				}
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// TestCrashRecoveryReportsAtMostOnce crashes a streaming run, reconciles it
// from a fresh orchestrator over the same journal, and checks that the reply
// is completed and transcribed exactly once and never reported failed.
func TestCrashRecoveryReportsAtMostOnce(t *testing.T) {
	rf := startRun(t, fixtureTaskImage, "fixture", fixtureProfile(), "crash")
	m := rf.multicaServer

	runCtx, cancelRun := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancelRun)

	hold := newTurnHold()
	defer hold.Release()
	agentFor := func(taskName string) (orchestrator.Agent, error) {
		p, err := rf.agentFor(taskName)
		if err != nil {
			return nil, err
		}
		return hold.wrap(p), nil
	}
	newOrchestrator := func(store journal.Store, client ax.Client) *orchestrator.Orchestrator {
		return orchestrator.New(orchestrator.Deps{
			Store:       store,
			Multica:     rf.multica,
			AX:          client,
			Credentials: kube.NewK8sCredentials(rf.cluster.client),
			AgentFor:    agentFor,
			Cfg:         rf.cfg,
		})
	}

	gate := &crashGate{Store: rf.store, Client: rf.ax}
	orch := newOrchestrator(gate, gate)
	if err := rf.multica.StartTask(runCtx, &rf.task); err != nil {
		t.Fatalf("StartTask: %v (multica calls: %s)", err, m.summary())
	}
	done := make(chan error, 1)
	go func() { done <- orch.HandleTask(runCtx, rf.task) }()

	// Crash point: streaming at cursor 1. The cursor advances only after the
	// reply's transcript post succeeds.
	deadline := time.Now().Add(60 * time.Second)
	for {
		run, err := rf.store.Run(runCtx, rf.task.TaskID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("read run: %v", err)
		}
		if err == nil && run.Status == "streaming" && run.EventCursor == "1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run never reached streaming at cursor 1: status=%q cursor=%q (multica calls: %s)",
				run.Status, run.EventCursor, m.summary())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := m.callsFor("complete"); got != 0 {
		t.Fatalf("/complete calls before the crash = %d, want 0", got)
	}

	gate.Crash()
	cancelRun()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("HandleTask returned nil after cancellation; the crash point was not reached")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("HandleTask did not return after cancellation")
	}

	run, err := rf.store.Run(context.Background(), rf.task.TaskID)
	if err != nil {
		t.Fatalf("read run after crash: %v", err)
	}
	if run.Status != "streaming" || run.EventCursor != "1" {
		t.Fatalf("run after crash: status=%q cursor=%q, want streaming/1 (multica calls: %s)",
			run.Status, run.EventCursor, m.summary())
	}

	probeEventReplay(t, rf)
	hold.Release()

	reconcileCtx, cancelReconcile := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancelReconcile()
	reconcile, err := newOrchestrator(rf.store, rf.ax).BeginReconcile(reconcileCtx)
	if err == nil {
		err = reconcile()
	}
	if err != nil {
		t.Fatalf("Reconcile: %v (multica calls: %s)", err, m.summary())
	}

	run, err = rf.store.Run(reconcileCtx, rf.task.TaskID)
	if err != nil {
		t.Fatalf("read run after reconcile: %v", err)
	}
	if run.Status != "done" {
		t.Fatalf("run status after reconcile = %q, want done (multica calls: %s)", run.Status, m.summary())
	}
	if got := m.callsFor("complete"); got != 1 {
		t.Fatalf("/complete calls = %d, want 1 (multica calls: %s)", got, m.summary())
	}
	if out := m.completeOutput(); !strings.Contains(out, fixture.Reply) {
		t.Fatalf("completion output = %q, want the fixture reply", out)
	}
	// The reply was transcribed before the crash and its event stays in the
	// durable log, so one reply transcript proves recovery did not repost it.
	if got := m.transcriptCount(fixture.Reply); got != 1 {
		t.Fatalf("reply transcript count = %d, want 1 (multica calls: %s)", got, m.summary())
	}
	if got := m.callsFor("fail"); got != 0 {
		t.Fatalf("FailTask calls = %d, want 0 (a recovered run must not be reported failed)", got)
	}
	waitForState(reconcileCtx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)
}

// probeEventReplay checks that the agent server's durable log replays the
// committed reply to a late subscriber, which is what lets recovery resume
// from the journaled cursor.
func probeEventReplay(t *testing.T, rf *runFixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sessionID := rf.run(t).ProviderSessionID
	if sessionID == "" {
		t.Fatal("no provider session ID journaled")
	}
	prov := orchestrator.AgentClient(agentclient.New(rf.cluster.actorClient(t, rf.taskName, rf.cluster.taskToken(rf.taskName))))
	sess, err := prov.Attach(ctx, sessionID)
	if err != nil {
		t.Fatalf("attach for the replay probe: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()
	events, err := sess.Events(ctx, "")
	if err != nil {
		t.Fatalf("open the event stream: %v", err)
	}
	select {
	case ev, ok := <-events:
		if !ok {
			t.Fatalf("event stream ended without the committed reply: %v", ctx.Err())
		}
		if ev.ID != "1" || ev.Kind != agentapi.EventMessagePart || !strings.Contains(ev.Text, fixture.Reply) {
			t.Fatalf("first replayed event = %+v, want event 1 with the fixture reply", ev)
		}
	case <-ctx.Done():
		t.Fatalf("event replay probe timed out: %v", ctx.Err())
	}
}

// keepWorking drops task suspends, so a failed run leaves its task WORKING.
type keepWorking struct{ ax.Client }

func (keepWorking) SuspendTask(context.Context, string, string) (*v1alpha1.Task, error) {
	return nil, nil
}

// TestAgentServerExitRecovers exits the agent server mid-run, then runs the
// issue again: after a normal suspend (the cold resume restarts the agent
// server), and with the task left WORKING (the bridge suspends and resumes
// it). Either way the task and its disk are kept.
func TestAgentServerExitRecovers(t *testing.T) {
	for _, tc := range []struct {
		name        string
		leftWorking bool
	}{{"suspended", false}, {"left working", true}} {
		t.Run(tc.name, func(t *testing.T) {
			rf := startRun(t, fixtureTaskImage, "fixture", fixtureProfile(), "agent-exit")
			m := rf.multicaServer

			first := rf.task
			first.TriggerCommentContent = fixture.ExitMarker
			if err := rf.multica.StartTask(rf.ctx, &first); err != nil {
				t.Fatalf("StartTask: %v", err)
			}
			client := rf.ax
			want := "SUSPENDED"
			if tc.leftWorking {
				client, want = keepWorking{rf.ax}, "WORKING"
			}
			orch := orchestrator.New(orchestrator.Deps{
				Store:       rf.store,
				Multica:     rf.multica,
				AX:          client,
				Credentials: kube.NewK8sCredentials(rf.cluster.client),
				AgentFor:    rf.agentFor,
				Cfg:         rf.cfg,
			})
			if err := orch.HandleTask(rf.ctx, first); err == nil {
				t.Fatal("HandleTask succeeded although the agent server exited mid-turn")
			}
			waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, want, 60*time.Second)
			before, err := rf.ax.GetTask(rf.ctx, rf.cfg.AX.Atespace, rf.taskName)
			if err != nil {
				t.Fatalf("GetTask: %v", err)
			}
			exitedSession := rf.run(t).ProviderSessionID

			second := rf.task
			second.TaskID = second.TaskID + "-2"
			second.PriorSessionID = exitedSession // as Multica hands back the pinned session
			if err := rf.multica.StartTask(rf.ctx, &second); err != nil {
				t.Fatalf("StartTask: %v", err)
			}
			if err := rf.orch.HandleTask(rf.ctx, second); err != nil {
				t.Fatalf("second HandleTask: %v (multica calls: %s)", err, m.summary())
			}
			run, err := rf.store.Run(rf.ctx, second.TaskID)
			if err != nil || run.Status != "done" {
				t.Fatalf("second run status = %q (err %v), want done (multica calls: %s)", run.Status, err, m.summary())
			}
			if exitedSession == "" || run.ProviderSessionID != exitedSession {
				t.Fatalf("second run session = %q, want the restarted agent server to keep %q", run.ProviderSessionID, exitedSession)
			}
			after, err := rf.ax.GetTask(rf.ctx, rf.cfg.AX.Atespace, rf.taskName)
			if err != nil {
				t.Fatalf("GetTask: %v", err)
			}
			if after.GetMetadata().GetUid() != before.GetMetadata().GetUid() {
				t.Fatal("the task was recreated; want it restarted with its disk")
			}
			waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)
		})
	}
}
