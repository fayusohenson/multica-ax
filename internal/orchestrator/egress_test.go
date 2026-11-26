package orchestrator

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/ax/axtest"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// egressConfig enables every egress input; the Multica URL's host (not its
// port) becomes a rule.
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

// A loopback or IP server URL is valid for local development but cannot be a
// gateway rule, which AX would reject for every task.
func TestNewSkipsLoopbackMulticaServerURL(t *testing.T) {
	for _, u := range []string{"http://localhost:8080", "http://127.0.0.1:8080", "https://10.0.0.1"} {
		cfg := testConfig()
		cfg.Multica.ServerURL = u
		var buf bytes.Buffer
		o := New(Deps{Cfg: cfg, Logger: slog.New(slog.NewTextHandler(&buf, nil))})
		require.Empty(t, o.multicaEgressHost, u)
		require.Contains(t, buf.String(), "no Multica egress rule", u)
	}
}

// Git hosts with a live credential, the model provider and the Multica host
// each get a credential-injecting rule with the right header and prefix.
func TestDeriveGatewayRules_RuleShapes(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()

	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", kube.GitCredentialRef("creds", "default", "github.com").Secret, "token", "real-pat"))

	p := h.cfg.Profiles["default"]
	rules, err := orch.deriveGatewayRules(context.Background(), taskName(task), "default", p, config.Binding{}, task.AgentID)
	require.NoError(t, err)
	require.Len(t, rules, 3)

	byHost := map[string]string{}
	prefixes := map[string]string{}
	headers := map[string]string{}
	for _, rule := range rules {
		require.Len(t, rule.GetHttps().GetHostnames(), 1)
		host := rule.GetHttps().GetHostnames()[0]
		replacements := rule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(replacements) > 0 {
			byHost[host] = replacements[0].GetCredentialUri()
			prefixes[host] = replacements[0].GetPrefix()
			headers[host] = replacements[0].GetHeader()
		} else {
			byHost[host] = ""
		}
	}
	require.Equal(t,
		"ate-secret://k8s.io/default/creds/multica-default-git-github.com/token",
		byHost["github.com"])
	require.Equal(t,
		"ate-secret://k8s.io/default/creds/multica-default-model/api-key",
		byHost["api.anthropic.com"])
	require.Equal(t,
		"ate-secret://k8s.io/default/creds/multica-task-token-"+taskName(task)+"/token",
		byHost["multica.example.com"])
	require.Equal(t, "Basic ", prefixes["github.com"])
	require.Equal(t, "", prefixes["api.anthropic.com"], "x-api-key carries the raw key")
	require.Equal(t, "Bearer ", prefixes["multica.example.com"])
	require.Equal(t, "Authorization", headers["github.com"])
	require.Equal(t, "x-api-key", headers["api.anthropic.com"])
	require.Equal(t, "Authorization", headers["multica.example.com"])
}

// Only git hosts that get a credential rule get a placeholder header, so git
// sends the header the gateway replaces and anonymous clones send none.
func TestTaskShape_GitAuthEnv(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value *string
		want  string
	}{
		{name: "missing"},
		{name: "empty", value: new("")},
		{name: "placeholder", value: new(kube.PlaceholderSecretValue)},
		{name: "real", value: new("real-pat"), want: "git.example.com\tPRIVATE-TOKEN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := egressConfig()
			p := cfg.Profiles["default"]
			p.GitHosts = []string{"git.example.com"}
			p.GitAuth = map[string]config.HostAuth{"git.example.com": {Header: "PRIVATE-TOKEN"}}
			cfg.Profiles["default"] = p
			h := newHarness(t, cfg)
			orch := h.orchestrator(newRecAX())
			if tc.value != nil {
				require.NoError(t, h.creds.EnsureSecret(context.Background(),
					"creds", kube.GitCredentialRef("creds", "default", "git.example.com").Secret, "token", *tc.value))
			}

			rules, err := orch.deriveGatewayRules(context.Background(), "multica-issue-1", "default", p, config.Binding{}, "agent-1")
			require.NoError(t, err)
			shape, _, err := taskShapeFor(cfg, "default", rules)
			require.NoError(t, err)
			got, ok := shape.Env[gitAuthEnvName]
			require.Equal(t, tc.want != "", ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// The Multica rule references the per-task token Secret.
func TestDeriveGatewayRules_TaskTokenSecretIsPerTask(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	p := h.cfg.Profiles["default"]

	first, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, config.Binding{}, "agent-1")
	require.NoError(t, err)
	second, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-2", "default", p, config.Binding{}, "agent-1")
	require.NoError(t, err)

	require.Contains(t, tokenRef(first), "multica-task-token-multica-issue-issue-1/token")
	require.Contains(t, tokenRef(second), "multica-task-token-multica-issue-issue-2/token")
	require.NotEqual(t, tokenRef(first), tokenRef(second))
}

func TestRunFingerprint_CoversProfileAndRepo(t *testing.T) {
	fp := func(name string, p config.Profile, repo string) string {
		return runFingerprint(name, p, config.Config{}, taskShape{}, nil, []multicaclient.Repo{{URL: repo}})
	}
	base := config.Profile{Model: "m"}
	f := fp("profile", base, "repo")
	require.Regexp(t, `^[0-9a-f]{64}-[0-9a-f]{64}$`, f)
	require.Equal(t, f, fp("profile", base, "repo"), "stable")

	for name, other := range map[string]string{
		"profile name": fp("other", base, "repo"),
		"repo":         fp("profile", base, "repo2"),
		"model":        fp("profile", config.Profile{Model: "m2"}, "repo"),
		"agent_config": fp("profile", config.Profile{Model: "m", AgentConfig: json.RawMessage(`{"websearch":false}`)}, "repo"),
		"mcp_servers": fp("profile", config.Profile{Model: "m",
			MCPServers: map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/v1"}}}, "repo"),
		"mcp_auth": fp("profile", config.Profile{Model: "m",
			MCPAuth: map[string]config.HostAuth{"mcp.example.com": {}}}, "repo"),
		"debug": fp("profile", config.Profile{Model: "m", Debug: true}, "repo"),
	} {
		require.NotEqual(t, f, other, name)
	}
	for _, w := range []string{config.WebToolsBuiltin, config.WebToolsOff} {
		require.Equal(t, f, fp("profile", config.Profile{Model: "m", WebTools: w}, "repo"), "web_tools applies per run")
	}
}

// Identical inputs hash identically; a credential appearing between runs
// changes the rules, so both the rules hash and the task fingerprint change.
func TestRunFingerprint_CoversDerivedRules(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	p := h.cfg.Profiles["default"]
	shape, _, err := taskShapeFor(h.cfg, "default", nil)
	require.NoError(t, err)
	derive := func() []*ateapipb.EgressRule {
		rules, err := orch.deriveGatewayRules(context.Background(), taskName(task), "default", p, config.Binding{}, task.AgentID)
		require.NoError(t, err)
		return rules
	}

	before := derive()
	require.Equal(t, rulesHash(before), rulesHash(derive()))

	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", kube.GitCredentialRef("creds", "default", "github.com").Secret, "token", "real-pat"))
	after := derive()

	require.NotEqual(t, rulesHash(before), rulesHash(after))
	require.NotEqual(t,
		runFingerprint("default", p, h.cfg, shape, before, task.Repos),
		runFingerprint("default", p, h.cfg, shape, after, task.Repos))
}

// Two concurrent tasks of one profile and binding each get their own gateway
// carrying their own token Secret. A shared gateway would let one task's
// creation snapshot capture the other task's token.
func TestEnsureGateway_PerTaskGateways(t *testing.T) {
	h := newHarness(t, egressConfig())
	base := axtest.New()
	sub := &recAX{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	p := h.cfg.Profiles["default"]

	task1, task2 := issueTask(), issueTask()
	task2.RunID, task2.TaskID, task2.IssueID = "run-2", "task-2", "issue-2"
	name1, name2 := taskName(task1), taskName(task2)
	rules1, err := orch.deriveGatewayRules(context.Background(), name1, "default", p, config.Binding{}, task1.AgentID)
	require.NoError(t, err)
	rules2, err := orch.deriveGatewayRules(context.Background(), name2, "default", p, config.Binding{}, task2.AgentID)
	require.NoError(t, err)
	shape, _, err := taskShapeFor(h.cfg, "default", rules1)
	require.NoError(t, err)

	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Go(func() { errs[0] = orch.createAndResumeTask(context.Background(), name1, task1, shape, rules1) })
	wg.Go(func() { errs[1] = orch.createAndResumeTask(context.Background(), name2, task2, shape, rules2) })
	wg.Wait()
	require.NoError(t, errors.Join(errs...))

	created := sub.createdSnapshot()
	require.Len(t, created, 2)
	for _, c := range created {
		require.Equal(t, c.name, c.spec.GetGateway().GetName(), "a task binds its own gateway")
	}

	gateways := sub.gatewaySnapshot()
	require.Len(t, gateways, 2)
	require.NotEqual(t, gateways[0].name, gateways[1].name)
	for _, gw := range gateways {
		require.Equal(t, "create", gw.action)
		require.Contains(t, []string{name1, name2}, gw.name)
		stored, err := base.GetGateway(context.Background(), h.cfg.AX.Atespace, gw.name)
		require.NoError(t, err)
		require.Contains(t, tokenRef(stored.GetSpec().GetEgress()), "multica-task-token-"+gw.name+"/token")
	}
}

// tokenRef extracts the credential URI of the Multica egress rule.
func tokenRef(rules []*ateapipb.EgressRule) string {
	for _, rule := range rules {
		if rule.GetHttps().GetHostnames()[0] == "multica.example.com" {
			return rule.GetHttps().GetEffects().GetReplaceHeaders()[0].GetCredentialUri()
		}
	}
	return ""
}

// A re-ensure with the same rules is served from the memo; changed rules are
// written through.
func TestEnsureGateway_MemoSkipsSameRulesEnsure(t *testing.T) {
	h := newHarness(t, egressConfig())
	base := axtest.New()
	sub := &recAX{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	p := h.cfg.Profiles["default"]

	rules, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, config.Binding{}, "agent-1")
	require.NoError(t, err)
	gw, err := orch.ensureGateway(context.Background(), "multica-issue-issue-1", rules)
	require.NoError(t, err)
	require.Equal(t, "multica-issue-issue-1", gw, "the gateway is named after the task")
	require.Equal(t, []string{"GetGateway", "CreateGateway"}, sub.callSnapshot())

	sub.resetCalls()
	_, err = orch.ensureGateway(context.Background(), "multica-issue-issue-1", rules)
	require.NoError(t, err)
	require.Empty(t, sub.callSnapshot(), "a memoized ensure makes no AX call")

	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", kube.GitCredentialRef("creds", "default", "github.com").Secret, "token", "real-pat"))
	rules2, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, config.Binding{}, "agent-1")
	require.NoError(t, err)
	require.NotEqual(t, rulesHash(rules), rulesHash(rules2))
	sub.resetCalls()
	_, err = orch.ensureGateway(context.Background(), "multica-issue-issue-1", rules2)
	require.NoError(t, err)
	require.Equal(t, []string{"GetGateway", "UpdateGateway"}, sub.callSnapshot())
}

// Deleting a task forgets its gateway memo entry, so the recreation writes
// the gateway again instead of binding a missing one.
func TestEnsureGateway_RecreatedAfterTaskDelete(t *testing.T) {
	h := newHarness(t, egressConfig())
	base := axtest.New()
	sub := &recAX{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	p := h.cfg.Profiles["default"]

	rules, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, config.Binding{}, "agent-1")
	require.NoError(t, err)
	_, err = orch.ensureGateway(context.Background(), "multica-issue-issue-1", rules)
	require.NoError(t, err)
	require.NoError(t, orch.deleteTaskAndGateway(context.Background(), "multica-issue-issue-1"))

	sub.resetCalls()
	_, err = orch.ensureGateway(context.Background(), "multica-issue-issue-1", rules)
	require.NoError(t, err)
	require.Contains(t, sub.callSnapshot(), "CreateGateway")
}

// A gateway whose stored rules drifted (e.g. a concurrent creator won with
// other rules) is updated in place.
func TestEnsureGateway_RepairsDrift(t *testing.T) {
	h := newHarness(t, egressConfig())
	base := axtest.New()
	orch := h.orchestrator(&recAX{Client: base, failOn: map[string]error{}})
	p := h.cfg.Profiles["default"]

	rules, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, config.Binding{}, "agent-1")
	require.NoError(t, err)

	gwName := "multica-issue-issue-1"
	_, err = base.CreateGateway(context.Background(), &v1.Gateway{
		Metadata: &v1.ObjectMeta{Atespace: h.cfg.AX.Atespace, Name: gwName},
		Spec:     &v1.GatewaySpec{Egress: []*ateapipb.EgressRule{}},
	})
	require.NoError(t, err)
	got, err := orch.ensureGateway(context.Background(), "multica-issue-issue-1", rules)
	require.NoError(t, err)
	require.Equal(t, gwName, got)

	stored, err := base.GetGateway(context.Background(), h.cfg.AX.Atespace, gwName)
	require.NoError(t, err)
	require.Len(t, stored.GetSpec().GetEgress(), len(rules), "the drifted gateway is updated in place")
}

// A binding credential always yields a rule referencing the agent's
// deterministic Secret, whatever that Secret currently holds.
func TestDeriveGatewayRules_BindingCredentialRuleEmitted(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	p := h.cfg.Profiles["default"]
	binding := config.Binding{Credentials: []config.HostCredential{{Host: "internal.example.com"}}}

	rules, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, binding, "agent-1")
	require.NoError(t, err)
	var found bool
	for _, rule := range rules {
		if rule.GetHttps().GetHostnames()[0] == "internal.example.com" {
			found = true
			replacements := rule.GetHttps().GetEffects().GetReplaceHeaders()
			require.NotEmpty(t, replacements)
			require.Equal(t,
				"ate-secret://k8s.io/default/creds/multica-agent-cred-agent-1-internal.example.com/token",
				replacements[0].GetCredentialUri())
		}
	}
	require.True(t, found, "the binding credential's rule is derived")
}

// On a host the profile also authenticates, an agent's credential replaces
// the profile's for that agent's tasks; other agents keep the profile's.
func TestDeriveGatewayRules_BindingCredentialOverridesProfileHost(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", kube.GitCredentialRef("creds", "default", "github.com").Secret, "token", "real-pat"))
	p := h.cfg.Profiles["default"]
	binding := config.Binding{Credentials: []config.HostCredential{{Host: "github.com"}}}

	githubCredential := func(binding config.Binding, agentID string) string {
		rules, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", p, binding, agentID)
		require.NoError(t, err)
		var uris []string
		for _, rule := range rules {
			if rule.GetHttps().GetHostnames()[0] == "github.com" {
				uris = append(uris, rule.GetHttps().GetEffects().GetReplaceHeaders()[0].GetCredentialUri())
			}
		}
		require.Len(t, uris, 1)
		return uris[0]
	}
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica-agent-cred-agent-1-github.com/token", githubCredential(binding, "agent-1"))
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica-default-git-github.com/token", githubCredential(config.Binding{}, "agent-2"))
}

// A credential read error fails the claim before the run is journaled; it is
// never treated as "no usable credential".
func TestHandleTask_DeriveFailureFailsClaimBeforeJournal(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()

	h.creds.getErr = errors.New("kubernetes unavailable")
	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "check git credential")

	_, getErr := h.store.Run(context.Background(), task.RunID)
	require.Error(t, getErr, "no run record is written when the derivation fails")
	require.Zero(t, h.prov.sess.promptCount())
}

// A gateway ensure failure stops the ensure before any provider session
// starts.
func TestEnsureTask_GatewayFailureFailsBeforeProviderStart(t *testing.T) {
	h := newHarness(t, egressConfig())
	base := axtest.New()
	base.Errors["CreateGateway"] = errors.New("gateway boom")
	orch := h.orchestrator(&recAX{Client: base, failOn: map[string]error{}})
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, _, err = orch.ensureForTest(context.Background(), t, &r, task)
	require.ErrorContains(t, err, "gateway boom")

	start, attach := h.prov.counts()
	require.Zero(t, start)
	require.Zero(t, attach)
}

func TestBuildTaskSpec_DebugProfile(t *testing.T) {
	cfg := testConfig()
	p := cfg.Profiles["default"]
	p.Debug = true
	cfg.Profiles["default"] = p
	h := newHarness(t, cfg)
	orch := h.orchestrator(newRecAX())

	shape, _, err := taskShapeFor(cfg, "default", nil)
	require.NoError(t, err)
	require.True(t, orch.buildTaskSpec("multica-issue-1", issueTask(), shape, "multica-issue-1").GetSpec().GetDebug())
}

func TestEnsureTask_CreateTaskBuildsSpec(t *testing.T) {
	h := newHarness(t, egressConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.True(t, fresh)

	created := sub.createdSnapshot()
	require.Len(t, created, 1)
	require.Equal(t, taskName(task), created[0].name)
	spec := created[0].spec
	require.Equal(t, h.cfg.AX.TaskImage, spec.GetProfile().GetImage())
	require.Equal(t, "2048Mi", spec.GetProfile().GetResources().GetLimits().GetMemory())
	require.Equal(t, "2000m", spec.GetProfile().GetResources().GetLimits().GetCpu())
	require.Equal(t, []string{"/usr/local/bin/multica-agent-server"}, spec.GetCommands())
	require.Equal(t, "issue-1", spec.GetSessionId())
	require.Equal(t, taskName(task), spec.GetGateway().GetName(), "the task binds its own per-task gateway")
	require.False(t, spec.GetDebug(), "ax ssh is opt-in per profile")

	env := map[string]string{}
	for _, ev := range spec.GetEnv() {
		env[ev.GetName()] = ev.GetValue()
	}
	require.Equal(t, h.cfg.AgentServerPassword, env["MULTICA_AGENT_SERVER_PASSWORD"])
	require.Equal(t, h.cfg.Multica.ServerURL, env["MULTICA_SERVER_URL"])
	require.Equal(t, kube.EgressHeaderPlaceholder, env["MULTICA_TOKEN"])
	require.NotContains(t, env["OPENCODE_CONFIG_CONTENT"], "credential", "the projection carries placeholders only")
}

func TestEnsureTask_ProfileTaskImage(t *testing.T) {
	cfg := egressConfig()
	p := cfg.Profiles["default"]
	p.TaskImage = "claude@sha256:" + strings.Repeat("1", 64)
	cfg.Profiles["default"] = p
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, _, err = orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)

	created := sub.createdSnapshot()
	require.Len(t, created, 1)
	require.Equal(t, p.TaskImage, created[0].spec.GetProfile().GetImage())
}

// The harness and the task image are baked into the task at creation, so a
// change to either replaces it.
func TestRunFingerprint_CoversHarnessAndTaskImage(t *testing.T) {
	base := testConfig()
	task := issueTask()
	fingerprint := func(mutate func(*config.Profile)) string {
		cfg := base
		cfg.Profiles = maps.Clone(base.Profiles)
		p := cfg.Profiles["default"]
		mutate(&p)
		cfg.Profiles["default"] = p
		shape, _, err := taskShapeFor(cfg, "default", nil)
		require.NoError(t, err)
		return runFingerprint("default", p, cfg, shape, nil, task.Repos)
	}

	unchanged := fingerprint(func(*config.Profile) {})
	require.Equal(t, unchanged, fingerprint(func(*config.Profile) {}))
	for name, mutate := range map[string]func(*config.Profile){
		"harness": func(p *config.Profile) {
			p.Harness = config.HarnessClaudeCode
			p.Agents = nil
		},
		"task_image": func(p *config.Profile) { p.TaskImage = "other@sha256:" + strings.Repeat("2", 64) },
	} {
		require.NotEqual(t, unchanged, fingerprint(mutate), name)
	}
}

// Resuming a task with a matching fingerprint leaves its task and gateway
// alone.
func TestEnsureTask_ResumeSkipsGateway(t *testing.T) {
	h := newHarness(t, egressConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()
	fp, _, _ := h.runFingerprintFor(t, orch, "default", task)

	seedRun(t, h, task, fp, "sess-existing")
	seedTask(t, sub, h.cfg, taskName(task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	_, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.False(t, fresh)
	calls := sub.callSnapshot()
	for _, call := range []string{"CreateGateway", "UpdateGateway", "DeleteGateway", "CreateTask"} {
		require.NotContains(t, calls, call)
	}
}

// Created tasks carry their Multica identity as labels.
func TestBuildTaskSpec_Labels(t *testing.T) {
	orch := newHarness(t, testConfig()).orchestrator(newRecAX())
	labels := func(task multicaclient.Task) map[string]string {
		return orch.buildTaskSpec("t", task, taskShape{}, "t").GetMetadata().GetLabels()
	}
	require.Equal(t, map[string]string{"multica.io/kind": "issue", "multica.io/agent": "agent-1", "multica.io/issue": "issue-1"}, labels(issueTask()))
	chat := multicaclient.Task{Kind: "chat", AgentID: "agent-1", ChatSessionID: "chat-1", TaskID: "task-1"}
	require.Equal(t, map[string]string{"multica.io/kind": "chat", "multica.io/agent": "agent-1", "multica.io/chat-session": "chat-1"}, labels(chat))
	squad := multicaclient.Task{Kind: "squad", AgentID: "agent/bad", TaskID: "task-1"}
	require.Equal(t, map[string]string{"multica.io/kind": "squad", "multica.io/task": "task-1"}, labels(squad), "an invalid value is omitted")
	require.Equal(t, map[string]string{"multica.io/kind": "autopilot", "multica.io/agent": "agent-1", "multica.io/task": "task-ap"}, labels(autopilotTask()))
	require.Equal(t, map[string]string{"multica.io/kind": "doc", "multica.io/agent": "agent-1", "multica.io/doc": "doc-1"}, labels(docTask()))
}

// The reaper treats an already-deleted task and gateway as reaped and drops
// the activity row.
func TestTTLReaper_DeleteTaskNotFoundTolerated(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)

	require.NoError(t, h.store.TouchActor(context.Background(), "gone-actor", time.Now().UTC().Add(-8*24*time.Hour)))
	require.NoError(t, orch.reapStaleTasks(context.Background()))
	calls := sub.callSnapshot()
	require.Contains(t, calls, "DeleteTask")
	require.Contains(t, calls, "DeleteGateway")
	stale, err := h.store.StaleActors(context.Background(), time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	require.NotContains(t, stale, "gone-actor")
}

func TestTTLReaper_InFlightRunKeepsTask(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)

	now := time.Now().UTC()
	require.NoError(t, h.store.TouchActor(context.Background(), "busy-task", now.Add(-8*24*time.Hour)))
	seedTask(t, sub, h.cfg, "busy-task")
	_, err := sub.ResumeTask(context.Background(), h.cfg.AX.Atespace, "busy-task")
	require.NoError(t, err)
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID: "run-live", TaskID: "task-live", Kind: "issue", Profile: "default",
		ActorName: "busy-task", Payload: []byte(`{}`),
		Deadline: now.Add(time.Hour), Status: statusStreaming,
	}))

	require.NoError(t, orch.reapStaleTasks(context.Background()))
	require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, "busy-task"),
		"the in-flight run's task is never deleted")
}

// The sweep prunes terminal runs older than the TTL, keeping a live task's
// latest ready run.
func TestTTLReaper_PrunesOldRuns(t *testing.T) {
	cfg := testConfig()
	cfg.AX.TaskTTL = 7 * 24 * time.Hour
	h := newHarness(t, cfg)
	orch := h.orchestrator(newRecAX())
	ctx := context.Background()

	old := time.Now().UTC().Add(-8 * 24 * time.Hour)
	require.NoError(t, h.store.TouchActor(ctx, "reaped-task", old))
	require.NoError(t, h.store.TouchActor(ctx, "live-task", time.Now().UTC()))
	for _, r := range []journal.Run{
		{ID: "run-reaped", ActorName: "reaped-task", Status: statusDone},
		{ID: "run-live-old", ActorName: "live-task", Status: statusFailed, UpdatedAt: old},
		{ID: "run-live-latest", ActorName: "live-task", Status: statusDone, UpdatedAt: old.Add(time.Minute)},
	} {
		r.TaskID, r.Kind, r.Profile, r.Fingerprint, r.Payload = "task-"+r.ID, "issue", "default", "fp", []byte(`{}`)
		r.Deadline = old.Add(time.Hour)
		if r.UpdatedAt.IsZero() {
			r.UpdatedAt = old
		}
		require.NoError(t, h.store.CreateRun(ctx, r))
	}

	require.NoError(t, orch.reapStaleTasks(ctx))
	for id, kept := range map[string]bool{"run-reaped": false, "run-live-old": false, "run-live-latest": true} {
		_, err := h.store.Run(ctx, id)
		if kept {
			require.NoError(t, err, id)
		} else {
			require.ErrorIs(t, err, sql.ErrNoRows, id)
		}
	}
}
