package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
	"github.com/fayusohenson/multica-substrate/internal/substrate/substratetest"
)

// The claim path provisions the resolved versioned template before actor
// creation, so an actor-image bump or a profile change self-heals on the next
// run instead of failing every claim with "actor template not found".
func TestHandleTask_EnsuresTemplateAtClaimTime(t *testing.T) {
	h := newHarness(t, testConfig())
	fake := substratetest.New()
	sub := &recSubstrate{Client: fake, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	task := issueTask()

	// The fake holds no template: the claim must create it and proceed.
	require.NoError(t, orch.HandleTask(context.Background(), task))

	name := h.fingerprintProfile("default").ActorTemplate
	require.NotEqual(t, "tmpl-a", name, "the versioned name is resolved")
	created, ok := fake.Templates[name]
	require.True(t, ok, "the claim created the template")
	require.Equal(t, h.cfg.Substrate.ActorImage, created.Image)
}

// Provisioning is memoized per process per template name: a second claim pays
// no EnsureTemplate call. A failed ensure is not memoized — the next claim
// retries.
func TestEnsureTemplateAtClaim_MemoizesSuccessNotFailure(t *testing.T) {
	h := newHarness(t, testConfig())
	fake := substratetest.New()
	orch := h.orchestrator(fake)
	spec, _, err := substrate.ActorTemplateSpec(h.cfg, "tmpl-a")
	require.NoError(t, err)

	require.NoError(t, orch.ensureTemplateAtClaim(context.Background(), spec))
	require.NoError(t, orch.ensureTemplateAtClaim(context.Background(), spec))
	require.Equal(t, 1, fake.CallsOf("EnsureTemplate"), "a memoized success skips the substrate write")

	fake.Errors["EnsureTemplate"] = errors.New("boom")
	other := spec
	other.Name = spec.Name + "-x"
	err = orch.ensureTemplateAtClaim(context.Background(), other)
	require.Error(t, err)
	err = orch.ensureTemplateAtClaim(context.Background(), other)
	require.Error(t, err, "a failed ensure is retried on the next claim")
	require.Equal(t, 3, fake.CallsOf("EnsureTemplate"))
}

// An ensure failure fails the claim before the journal write (the claim is
// re-deliverable; no run record is stranded in claimed).
func TestHandleTask_TemplateEnsureFailureFailsClaim(t *testing.T) {
	h := newHarness(t, testConfig())
	fake := substratetest.New()
	fake.Errors["EnsureTemplate"] = errors.New("boom")
	orch := h.orchestrator(fake)
	task := issueTask()

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ensure actor template")

	_, getErr := h.store.Run(context.Background(), task.RunID)
	require.Error(t, getErr, "no run record is written when provisioning fails")
}

// The golden-snapshot wait joins the ensure, and a wait failure is not
// memoized: the next claim retries the whole ensure.
func TestEnsureTemplateAtClaim_WaitsForGoldenSnapshot(t *testing.T) {
	h := newHarness(t, testConfig())
	fake := substratetest.New()
	orch := h.orchestrator(fake)
	spec, _, err := substrate.ActorTemplateSpec(h.cfg, "tmpl-a")
	require.NoError(t, err)

	require.NoError(t, orch.ensureTemplateAtClaim(context.Background(), spec))
	require.Equal(t, 1, fake.CallsOf("WaitForTemplateReady"))

	// A wait failure (the snapshot never compiling) is not memoized.
	other := spec
	other.Name = spec.Name + "-x"
	fake.Errors["WaitForTemplateReady"] = errors.New("golden snapshot build failed")
	err = orch.ensureTemplateAtClaim(context.Background(), other)
	require.Error(t, err)
	err = orch.ensureTemplateAtClaim(context.Background(), other)
	require.Error(t, err, "a failed wait is retried on the next claim")
	require.Equal(t, 3, fake.CallsOf("EnsureTemplate"), "the ensure re-runs after a failed wait (1 initial + 2 retries)")
}

// A template deleted after a memoized provisioning success must not wedge
// every claim until restart: actor creation reports ErrNotFound, the memo
// drops, and the NEXT claim re-provisions the template.
func TestHandleTask_TemplateDeletedAfterMemoReprovisionsNextClaim(t *testing.T) {
	h := newHarness(t, testConfig())
	fake := substratetest.New()
	sub := &recSubstrate{Client: fake, failOn: map[string]error{}}
	orch := h.orchestrator(sub)

	// Claim one provisions and memoizes the versioned template.
	require.NoError(t, orch.HandleTask(context.Background(), issueTask()))
	name := h.fingerprintProfile("default").ActorTemplate
	require.Equal(t, 1, fake.CallsOf("EnsureTemplate"))

	// The live template is deleted out-of-band (the README's manual
	// old-template cleanup can hit the active one). Actor creation now
	// reports the missing template.
	delete(fake.Templates, name)
	missing := multicaclient.Task{
		RunID: "run-2", TaskID: "task-2", RuntimeID: "rt-1", WorkspaceID: "ws-1",
		AgentID: "agent-1", Kind: "issue", IssueID: "issue-2", IssueTitle: "Second",
		RepoURL: "https://github.com/acme/repo.git", Branch: "main", AuthToken: "mat_token2",
	}
	sub.failOn["CreateActor"] = fmt.Errorf("substrate: CreateActor %s: %w", actorName(missing), substrate.ErrNotFound)

	// Claim two fails loudly (the run is reported via FailTask by the claim
	// loop in production) and pays no EnsureTemplate: the memo still says
	// the template exists.
	err := orch.HandleTask(context.Background(), missing)
	require.Error(t, err)
	require.Contains(t, err.Error(), "create actor")
	require.Equal(t, 1, fake.CallsOf("EnsureTemplate"), "the memoized success skips the substrate write")

	// The memo dropped, so claim three re-provisions and completes.
	sub.failOn["CreateActor"] = nil
	third := missing
	third.RunID = "run-3"
	third.TaskID = "task-3"
	third.IssueID = "issue-3"
	require.NoError(t, orch.HandleTask(context.Background(), third))

	require.Equal(t, 2, fake.CallsOf("EnsureTemplate"), "the claim after the NotFound re-provisions")
	require.Equal(t, 2, fake.CallsOf("WaitForTemplateReady"))
	r, err := h.store.Run(context.Background(), third.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
}
