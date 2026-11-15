//go:build integration

// The real-OpenCode suite: the production actor image (the genuine opencode
// v2 binary) instead of the fixture agent. The model is mocked on localhost
// inside the actor — the model is not what the suite exercises. The dead
// variant points the provider at a refused port so the failure path is
// deterministic and needs no internet.
package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Name includes the digest prefix because ateapi templates are immutable.
func (c *cluster) ensureRealOpenCodeTemplate(t *testing.T, configFile string) string {
	t.Helper()
	if c.opencodeRealImage == "" {
		t.Skip("real-OpenCode image digest unknown; run `mise run kind-up` or set INTEGRATION_OPENCODE_IMAGE")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	adapter := c.adapter(t, c.config(t))
	name := "multica-it-real-" + digestPrefix(c.opencodeRealImage) + "-" + configFile
	spec := substrate.TemplateSpec{
		Name:             name,
		Image:            c.opencodeRealImage,
		MemoryMB:         1024,
		CPUMillis:        1000,
		SnapshotFidelity: "MEMORY",
		MountTrustBundle: true,
		Env: map[string]string{
			"OPENCODE_SERVER_PASSWORD": fixturePassword,
			"OPENCODE_CONFIG":          "/" + configFile + ".json",
			// The worker pod's actor log pipe captures the actor's stderr, so
			// these make the real server's turn/model decisions visible in
			// `kubectl logs` for the suite.
			"OPENCODE_PRINT_LOGS": "1",
			"OPENCODE_LOG_LEVEL":  "DEBUG",
		},
	}
	if err := adapter.EnsureTemplate(ctx, spec); err != nil {
		t.Fatalf("EnsureTemplate: %v", err)
	}
	return name
}

// A provider error surfaces as an error transcript only; FailTask is ClaimLoop's job.
func TestRealOpenCodeProviderError(t *testing.T) {
	rf := startRun(t, func(c *cluster) string { return c.ensureRealOpenCodeTemplate(t, "dead-opencode") },
		"real", "mock/mock-model", "", "real-error")
	ctx, adapter, actorName := rf.ctx, rf.adapter, rf.actorName
	multicaServer := rf.multicaServer

	if err := rf.multica.StartTask(ctx, rf.task); err != nil {
		t.Fatalf("StartTask: %v (multica calls: %s)", err, multicaServer.summary())
	}

	err := rf.orch.HandleTask(ctx, rf.task)
	if err == nil {
		t.Fatalf("HandleTask succeeded; want a provider error (multica calls: %s)", multicaServer.summary())
	}
	t.Logf("provider error surfaced as: %v", err)
	if strings.Contains(err.Error(), "context deadline exceeded") {
		t.Fatalf("the provider error must surface promptly, not via the run deadline: %v", err)
	}

	run, err := rf.store.Run(ctx, rf.task.RunID)
	if err != nil {
		t.Fatalf("read run: %v", err)
	}
	if run.Status != "failed" {
		t.Fatalf("run status = %q, want failed (err: %v; multica calls: %s)", run.Status, err, multicaServer.summary())
	}
	if !multicaServer.transcriptHasType("error") {
		t.Fatalf("transcripts = %v, want an error transcript (err: %v; multica calls: %s)", multicaServer.transcripts(), err, multicaServer.summary())
	}
	// FailTask is ClaimLoop's job; this test drives HandleTask directly, so the
	// daemon must see the error transcript but no /fail.
	if got := multicaServer.callsFor("fail"); got != 0 {
		t.Fatalf("/fail calls = %d, want 0 (the claim loop reports failures, not HandleTask)", got)
	}
	if got := multicaServer.callsFor("complete"); got != 0 {
		t.Fatalf("/complete calls = %d, want 0 (multica calls: %s)", got, multicaServer.summary())
	}
	if seq := multicaServer.statusSequence(); len(seq) > 0 && seq[0] != "in_progress" {
		t.Fatalf("issue statuses = %v, want in_progress first", seq)
	}
	if strings.Join(multicaServer.statusSequence(), ",") == "in_progress,in_review" {
		t.Fatalf("issue statuses = %v, a failed run must not move the issue to in_review", multicaServer.statusSequence())
	}

	waitForState(t, ctx, adapter, actorName, "SUSPENDED", 60*time.Second)
}

// Real opencode turn end to end: completion output, transcript, in_review, suspended actor.
func TestRealOpenCodeHappyPath(t *testing.T) {
	rf := startRun(t, func(c *cluster) string { return c.ensureRealOpenCodeTemplate(t, "mock-opencode") },
		"real", "mock/mock-model", "", "real-ok")
	ctx, adapter, actorName := rf.ctx, rf.adapter, rf.actorName
	multicaServer := rf.multicaServer

	if err := rf.multica.StartTask(ctx, rf.task); err != nil {
		t.Fatalf("StartTask: %v (multica calls: %s)", err, multicaServer.summary())
	}
	if err := rf.orch.HandleTask(ctx, rf.task); err != nil {
		t.Fatalf("HandleTask: %v (multica calls: %s)", err, multicaServer.summary())
	}

	run, err := rf.store.Run(ctx, rf.task.RunID)
	if err != nil {
		t.Fatalf("read run: %v", err)
	}
	if run.Status != "done" {
		t.Fatalf("run status = %q, want done (multica calls: %s)", run.Status, multicaServer.summary())
	}
	if !strings.Contains(multicaServer.completeOutput(), "real OpenCode completed the turn") {
		t.Fatalf("completion output = %q, want the mock model's reply", multicaServer.completeOutput())
	}
	if !multicaServer.transcriptContains("real OpenCode completed the turn") {
		t.Fatalf("transcripts = %v, want the mock model's reply", multicaServer.transcripts())
	}
	if seq := multicaServer.statusSequence(); strings.Join(seq, ",") != "in_progress,in_review" {
		t.Fatalf("issue statuses = %v, want [in_progress in_review]", seq)
	}

	waitForState(t, ctx, adapter, actorName, "SUSPENDED", 60*time.Second)
}
