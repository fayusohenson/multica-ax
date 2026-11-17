package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Enables all egress inputs; the Multica URL host (not port) becomes a rule.
func egressConfig() config.Config {
	cfg := testConfig()
	cfg.Multica.ServerURL = "https://multica.example.com:8443"
	p := cfg.Profiles["default"]
	p.GitHosts = []string{"github.com"}
	p.ModelProvider = "anthropic"
	cfg.Profiles["default"] = p
	return cfg
}

func TestNewWarnsOnUnparseableMulticaServerURL(t *testing.T) {
	cfg := testConfig()
	cfg.Multica.ServerURL = "not a url"
	var buf bytes.Buffer
	o := New(Deps{Cfg: cfg, Logger: slog.New(slog.NewTextHandler(&buf, nil))})

	require.Empty(t, o.multicaEgressHost)
	require.Contains(t, buf.String(), "no Multica egress rule")
}

func TestEnsureActor_AppliesEgressPolicyOnCreate(t *testing.T) {
	h := newHarness(t, egressConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", substrate.GitCredentialRef("creds", "default", "github.com").Secret, "token", "real-pat"))
	_, _, err = orch.ensureActor(context.Background(), &r, task, h.cfg.Profiles["default"], nil)
	require.NoError(t, err)

	writes := sub.policySnapshot()
	require.Len(t, writes, 1)
	require.Equal(t, actorName(task), writes[0].actor)
	require.Len(t, writes[0].rules, 3)

	byHost := map[string]string{}
	prefixes := map[string]string{}
	headers := map[string]string{}
	for _, rule := range writes[0].rules {
		require.Len(t, rule.Hostnames, 1)
		byHost[rule.Hostnames[0]] = rule.CredentialURI
		prefixes[rule.Hostnames[0]] = rule.Prefix
		headers[rule.Hostnames[0]] = rule.Header
	}
	require.Equal(t,
		"ate-secret://k8s.io/default/creds/multica-default-git-github.com/token",
		byHost["github.com"])
	require.Equal(t,
		"ate-secret://k8s.io/default/creds/multica-default-model/api-key",
		byHost["api.anthropic.com"])
	require.Equal(t,
		"ate-secret://k8s.io/default/creds/multica-task-token-multica-issue-issue-1/token",
		byHost["multica.example.com"])
	require.Equal(t, "Basic ", prefixes["github.com"])
	require.Equal(t, "", prefixes["api.anthropic.com"], "x-api-key carries the raw key")
	require.Equal(t, "Bearer ", prefixes["multica.example.com"])
	require.Equal(t, "Authorization", headers["github.com"])
	require.Equal(t, "x-api-key", headers["api.anthropic.com"])
	require.Equal(t, "Authorization", headers["multica.example.com"])
}

func TestEnsureActor_AppliesEgressPolicyOnResume(t *testing.T) {
	h := newHarness(t, egressConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "sess-existing")
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), p.ActorTemplate))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err)
	require.False(t, fresh)

	writes := sub.policySnapshot()
	require.Len(t, writes, 1, "resumed actors are backfilled")
	require.Equal(t, actorName(task), writes[0].actor)
	require.Contains(t, sub.callSnapshot(), "EnsureEgressPolicy")
}

func TestEnsureActor_EmptyRulesSkipsPolicy(t *testing.T) {
	h := newHarness(t, testConfig()) // no Multica URL, git hosts, or model provider
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, _, err = orch.ensureActor(context.Background(), &r, task, h.cfg.Profiles["default"], nil)
	require.NoError(t, err)

	require.Empty(t, sub.policySnapshot())
	require.NotContains(t, sub.callSnapshot(), "EnsureEgressPolicy")
}

func TestEnsureActor_PolicyFailureFailsBeforeProviderStart(t *testing.T) {
	h := newHarness(t, egressConfig())
	sub := newRecSubstrate()
	sub.failOn["EnsureEgressPolicy"] = errors.New("policy boom")
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, _, err = orch.ensureActor(context.Background(), &r, task, h.cfg.Profiles["default"], nil)
	require.ErrorContains(t, err, "policy boom")

	start, attach := h.prov.counts()
	require.Zero(t, start, "no provider session may start before the egress policy is in place")
	require.Zero(t, attach)
}

func TestEnsureActor_CreateActorUsesProfileActorTemplate(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, fresh, err := orch.ensureActor(context.Background(), &r, task, h.cfg.Profiles["default"], nil)
	require.NoError(t, err)
	require.True(t, fresh)

	created := sub.createdSnapshot()
	require.Len(t, created, 1)
	require.Equal(t, actorName(task), created[0].name)
	require.Equal(t, "tmpl-a", created[0].template, "the profile template, not the profile name %q", r.Profile)
}
