//go:build integration

// Copyright 2026 The Multica Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package integration

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/orchestrator"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// crashGate wraps the journal store and the substrate client a "crashed"
// bridge process holds. Once Crash has been called, every journal write fails
// and actor suspends are dropped, mimicking a process that is gone: the run
// keeps exactly the durable state it had at the crash point, which is what a
// real crash leaves behind because the dying process cannot write either.
type crashGate struct {
	journal.Store
	substrate.Client
	gate atomic.Bool
}

// Crash cuts the wrapped process off from every journal write and actor
// suspend.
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

// SuspendActor is dropped after the crash: a dead process suspends nothing,
// and the recovery pass must find the actor still running.
func (g *crashGate) SuspendActor(ctx context.Context, actorName string, synchronous bool) error {
	if g.gate.Load() {
		return nil
	}
	return g.Client.SuspendActor(ctx, actorName, synchronous)
}

// ensureDelayedFixtureTemplate ensures a fixture-agent template whose turns
// pause between the assistant text and the terminal execution event
// (FIXTURE_TURN_DELAY), so the suite can interrupt a run mid-stream. The name
// includes the digest prefix because ateapi templates are immutable.
func ensureDelayedFixtureTemplate(t *testing.T, c *cluster) string {
	t.Helper()
	if c.fixtureImage == "" {
		t.Skip("fixture image digest unknown; run `mise run kind-up` or set INTEGRATION_FIXTURE_IMAGE")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	adapter := c.adapter(t, c.config(t))
	digest := digestPrefix(c.fixtureImage)
	name := "multica-it-fixture-" + digest + "-delay"
	spec := substrate.TemplateSpec{
		Name:             name,
		Image:            c.fixtureImage,
		MemoryMB:         512,
		CPUMillis:        500,
		SnapshotFidelity: "MEMORY",
		MountTrustBundle: true,
		Env: map[string]string{
			"OPENCODE_SERVER_PASSWORD": fixturePassword,
			"FIXTURE_TURN_DELAY":       "60s",
		},
	}
	if err := adapter.EnsureTemplate(ctx, spec); err != nil {
		t.Fatalf("EnsureTemplate: %v", err)
	}
	return name
}

// TestCrashRecoveryReportsAtMostOnce interrupts a streaming run the way a
// bridge crash does, reconciles it from a fresh orchestrator over the same
// journal store, and asserts the reporting stayed at-most-once: the reply is
// completed and transcribed exactly once and never reported failed.
func TestCrashRecoveryReportsAtMostOnce(t *testing.T) {
	rf := startRun(t, func(c *cluster) string { return ensureDelayedFixtureTemplate(t, c) },
		"fixture", "fixture/fixture-model", "anthropic", "crash")

	// Phase 1 runs on a context this test owns, so it can cancel mid-stream.
	runCtx, cancelRun := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancelRun)

	// Phase 1 writes through the gate; after the crash the gate blocks every
	// journal write, so the run keeps the durable state it had.
	gate := &crashGate{Store: rf.store, Client: rf.adapter}
	orch := orchestrator.New(orchestrator.Deps{
		Store:       gate,
		Multica:     rf.multica,
		Substrate:   gate,
		Credentials: substrate.NewK8sCredentials(rf.cluster.client),
		ProviderFor: rf.providerFor,
		Cfg:         rf.cfg,
	})

	if err := rf.multica.StartTask(runCtx, rf.task); err != nil {
		t.Fatalf("StartTask: %v (multica calls: %s)", err, rf.multicaServer.summary())
	}

	done := make(chan error, 1)
	go func() { done <- orch.HandleTask(runCtx, rf.task) }()

	// Wait for the crash point: the run is durably streaming and the assistant
	// reply's transcript was already reported (the cursor only advances after
	// the transcript post succeeds). The delayed fixture holds the turn open
	// between the reply and the terminal event, so this point is stable.
	deadline := time.Now().Add(60 * time.Second)
	for {
		run, err := rf.store.Run(runCtx, rf.task.RunID)
		if errors.Is(err, sql.ErrNoRows) {
			// HandleTask has not journaled the run yet.
		} else if err != nil {
			t.Fatalf("read run: %v", err)
		} else if run.Status == "streaming" && run.EventCursor == "1" {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("run never reached streaming at cursor 1: status=%q cursor=%q (multica calls: %s)",
				run.Status, run.EventCursor, rf.multicaServer.summary())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := rf.multicaServer.callsFor("complete"); got != 0 {
		t.Fatalf("/complete calls before the crash = %d, want 0", got)
	}

	// Crash: cut the process off from every journal write, then kill its
	// context. Nothing it does afterwards may count.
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

	run, err := rf.store.Run(context.Background(), rf.task.RunID)
	if err != nil {
		t.Fatalf("read run after crash: %v", err)
	}
	if run.Status != "streaming" || run.EventCursor != "1" {
		t.Fatalf("run after crash: status=%q cursor=%q, want streaming/1 (multica calls: %s)",
			run.Status, run.EventCursor, rf.multicaServer.summary())
	}

	// The fixture agent's event bus replays committed events to a subscriber
	// that connects late — the documented test extension the bridge's
	// cursor-skip logic relies on. Probe it through the same router path and
	// auth the bridge's provider uses.
	probeEventReplay(t, rf)

	// Phase 2: a fresh orchestrator over the same journal store reconciles the
	// interrupted run.
	reconcileCtx, cancelReconcile := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancelReconcile()
	orch2 := orchestrator.New(orchestrator.Deps{
		Store:       rf.store,
		Multica:     rf.multica,
		Substrate:   rf.adapter,
		Credentials: substrate.NewK8sCredentials(rf.cluster.client),
		ProviderFor: rf.providerFor,
		Cfg:         rf.cfg,
	})
	if err := orch2.Reconcile(reconcileCtx); err != nil {
		t.Fatalf("Reconcile: %v (multica calls: %s)", err, rf.multicaServer.summary())
	}

	// At-most-once: exactly one completion, one reply transcript, no failure
	// report. The reply transcript count also proves the bridge skipped the
	// text event the fixture replayed on its re-subscribe: a duplicate post
	// would make it 2.
	run, err = rf.store.Run(reconcileCtx, rf.task.RunID)
	if err != nil {
		t.Fatalf("read run after reconcile: %v", err)
	}
	if run.Status != "done" {
		t.Fatalf("run status after reconcile = %q, want done (multica calls: %s)",
			run.Status, rf.multicaServer.summary())
	}
	if got := rf.multicaServer.callsFor("complete"); got != 1 {
		t.Fatalf("/complete calls = %d, want 1 (multica calls: %s)", got, rf.multicaServer.summary())
	}
	if out := rf.multicaServer.completeOutput(); !strings.Contains(out, "fixture agent completed the task") {
		t.Fatalf("completion output = %q, want the fixture reply", out)
	}
	if got := rf.multicaServer.transcriptCount("fixture agent completed the task"); got != 1 {
		t.Fatalf("reply transcript count = %d, want 1 (multica calls: %s)", got, rf.multicaServer.summary())
	}
	if got := rf.multicaServer.callsFor("fail"); got != 0 {
		t.Fatalf("FailTask calls = %d, want 0 (a recovered run must not be reported failed)", got)
	}
	waitForState(t, reconcileCtx, rf.adapter, rf.actorName, "SUSPENDED", 60*time.Second)
}

// probeEventReplay connects to the fixture agent's global event bus through
// the actor router (the same route and auth the bridge's provider uses) after
// the turn's first event is already committed, and requires the documented
// replay extension: the late subscriber receives the committed reply event
// again. The real OpenCode bus is live-only; the bridge's client-side
// cursor-skip exists for servers that replay like this one does.
func probeEventReplay(t *testing.T, rf *runFixture) {
	t.Helper()
	client := rf.cluster.routerClient(t, rf.cfg, rf.actorName)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/event?after=0", nil)
	if err != nil {
		t.Fatalf("build event bus probe: %v", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("open event bus probe: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("event bus probe: HTTP %d", resp.StatusCode)
	}

	type probeResult struct {
		replayed bool
		err      error
	}
	results := make(chan probeResult, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		var data strings.Builder
		for scanner.Scan() {
			line := scanner.Text()
			if line != "" {
				if rest, ok := strings.CutPrefix(line, "data: "); ok {
					data.WriteString(rest)
				}
				continue
			}
			if data.Len() == 0 {
				continue
			}
			payload := data.String()
			data.Reset()
			var event struct {
				Type    string `json:"type"`
				Durable struct {
					Seq int64 `json:"seq"`
				} `json:"durable"`
				Data struct {
					Text string `json:"text"`
				} `json:"data"`
			}
			if err := json.Unmarshal([]byte(payload), &event); err != nil {
				results <- probeResult{err: fmt.Errorf("decode replayed event: %w", err)}
				return
			}
			if event.Type == "session.text.ended" &&
				event.Durable.Seq == 1 &&
				strings.Contains(event.Data.Text, "fixture agent completed the task") {
				results <- probeResult{replayed: true}
				return
			}
		}
		if err := scanner.Err(); err != nil {
			results <- probeResult{err: fmt.Errorf("read event bus: %w", err)}
			return
		}
		results <- probeResult{}
	}()
	select {
	case result := <-results:
		if result.err != nil {
			t.Fatalf("event bus replay probe: %v", result.err)
		}
		if !result.replayed {
			t.Fatal("event bus replay probe ended without the committed text event")
		}
	case <-ctx.Done():
		t.Fatalf("event bus replay probe timed out: %v", ctx.Err())
	}
}
