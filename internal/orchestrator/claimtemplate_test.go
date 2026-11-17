package orchestrator

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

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
