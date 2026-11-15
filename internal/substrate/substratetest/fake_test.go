package substratetest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

const sampleDigest = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

func sampleSpec() substrate.TemplateSpec {
	return substrate.TemplateSpec{
		Name:             "opencode",
		Image:            "ghcr.io/fayusohenson/multica-substrate-actor-opencode:dev@sha256:" + sampleDigest,
		MemoryMB:         2048,
		CPUMillis:        500,
		SnapshotFidelity: "MEMORY",
		Command:          []string{"opencode"},
		Args:             []string{"serve"},
		Env:              map[string]string{"OPENCODE_SERVER_PASSWORD": "secret"},
		MountTrustBundle: true,
	}
}

func mustState(t *testing.T, c substrate.Client, name string) substrate.ActorState {
	t.Helper()
	s, err := c.ActorState(context.Background(), name)
	require.NoError(t, err)
	return s
}

func TestFakeLifecycle(t *testing.T) {
	c := New()
	ctx := context.Background()

	require.Equal(t, "NOTFOUND", mustState(t, c, "a1").State)

	require.NoError(t, c.CreateActor(ctx, "a1", "tpl"))

	s, err := c.ResumeActor(ctx, "a1")
	require.NoError(t, err)
	require.Equal(t, "RUNNING", s.State)

	s = mustState(t, c, "a1")
	require.Equal(t, "RUNNING", s.State)

	require.NoError(t, c.SuspendActor(ctx, "a1", false))
	require.Equal(t, "SUSPENDED", mustState(t, c, "a1").State)

	require.NoError(t, c.DeleteActor(ctx, "a1"))
	require.Equal(t, "NOTFOUND", mustState(t, c, "a1").State)
}

func TestFakeResumeLatency(t *testing.T) {
	c := New()
	c.ResumeLatency = 50 * time.Millisecond
	ctx := context.Background()
	require.NoError(t, c.CreateActor(ctx, "a1", "tpl"))

	start := time.Now()
	_, err := c.ResumeActor(ctx, "a1")
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
}

func TestFakeResumeActorMissing(t *testing.T) {
	c := New()
	c.ResumeLatency = 20 * time.Millisecond
	// NOTFOUND with nil error, and no latency wait.
	start := time.Now()
	s, err := c.ResumeActor(context.Background(), "ghost")
	require.NoError(t, err)
	require.Equal(t, substrate.StateNotFound, s.State)
	require.Less(t, time.Since(start), 20*time.Millisecond)
}

func TestFakeErrors(t *testing.T) {
	c := New()
	ctx := context.Background()
	require.NoError(t, c.CreateActor(ctx, "a1", "tpl"))

	injected := errors.New("boom")
	c.Errors = map[string]error{"ResumeActor": injected}

	_, err := c.ResumeActor(ctx, "a1")
	require.ErrorIs(t, err, injected)
	require.Equal(t, "SUSPENDED", mustState(t, c, "a1").State)
}

func TestFakeSuspendMissingActor(t *testing.T) {
	c := New()
	err := c.SuspendActor(context.Background(), "ghost", false)
	require.ErrorIs(t, err, substrate.ErrNotFound)

	err = c.RevertActor(context.Background(), "ghost")
	require.ErrorIs(t, err, substrate.ErrNotFound)

	err = c.DeleteActor(context.Background(), "ghost")
	require.NoError(t, err) // delete is idempotent
}

func TestFakeValidations(t *testing.T) {
	c := New()
	ctx := context.Background()

	err := c.EnsureTemplate(ctx, substrate.TemplateSpec{Name: "tpl", Image: "repo:latest"})
	require.Error(t, err)

	err = c.EnsureTemplate(ctx, substrate.TemplateSpec{Name: "tpl", Image: "repo@sha256:abc"})
	require.Error(t, err)

	err = c.EnsureEgressPolicy(ctx, "a1", nil)
	require.Error(t, err)

	spec := sampleSpec()
	require.NoError(t, c.EnsureTemplate(ctx, spec))
	require.Equal(t, spec, c.Templates["opencode"])

	rules := []substrate.EgressRule{{Hostnames: []string{"github.com"}, Header: "Authorization", Prefix: "Basic ", CredentialURI: "ate-secret://k8s.io/default/ns/s/k"}}
	require.NoError(t, c.EnsureEgressPolicy(ctx, "a1", rules))
	require.Len(t, c.Policies["a1"], 1)
}

func TestFakeConcurrency(t *testing.T) {
	c := New()
	ctx := context.Background()
	c.ResumeLatency = time.Millisecond

	const n = 50
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			name := fmt.Sprintf("a%02d", i)
			if err := c.CreateActor(ctx, name, "tpl"); err != nil {
				errs <- err
				return
			}
			if _, err := c.ResumeActor(ctx, name); err != nil {
				errs <- err
				return
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent op failed: %v", err)
	}
	for i := range n {
		name := fmt.Sprintf("a%02d", i)
		require.Equal(t, "RUNNING", mustState(t, c, name).State)
	}
}

func TestFakeEnsureAtespace(t *testing.T) {
	ctx := context.Background()
	f := New()
	require.NoError(t, f.EnsureAtespace(ctx, "multica-it"))
	require.True(t, f.Atespaces["multica-it"])
	require.NoError(t, f.EnsureAtespace(ctx, "multica-it"), "idempotent")
	require.ErrorContains(t, f.EnsureAtespace(ctx, ""), "empty atespace")

	f.Errors["EnsureAtespace"] = errors.New("boom")
	require.EqualError(t, f.EnsureAtespace(ctx, "other"), "boom")
}

func TestFakeValidDigestRejectsUppercase(t *testing.T) {
	upper := strings.ToUpper(sampleDigest)
	require.NotEqual(t, sampleDigest, upper)
	c := New()
	err := c.EnsureTemplate(context.Background(), substrate.TemplateSpec{Name: "tpl", Image: "repo@sha256:" + upper})
	require.Error(t, err, "digest hex must be lowercase")
}

func TestFakeCheckTemplate(t *testing.T) {
	ctx := context.Background()
	f := New()

	err := f.CheckTemplate(ctx, sampleSpec())
	require.ErrorIs(t, err, substrate.ErrNotFound)

	require.NoError(t, f.EnsureTemplate(ctx, sampleSpec()))
	require.NoError(t, f.CheckTemplate(ctx, sampleSpec()))

	drifted := sampleSpec()
	drifted.Image = "ghcr.io/other/image@sha256:" + sampleDigest
	var drift *substrate.ErrTemplateDrift
	require.ErrorAs(t, f.CheckTemplate(ctx, drifted), &drift)
	require.Equal(t, "opencode", drift.Name)
}
