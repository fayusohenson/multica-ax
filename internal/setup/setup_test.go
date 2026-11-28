package setup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// setupConfig has four optional git refs and three required endpoint refs.
func setupConfig() config.Config {
	cfg := config.Config{
		Endpoints: map[string]config.ModelEndpoint{
			"anthropic": {Type: agentapi.EndpointAnthropic},
			"openai":    {Type: agentapi.EndpointOpenAIResponses},
			"router":    {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://openrouter.ai/api/v1", Models: []config.EndpointModel{{ID: "m"}}},
		},
		Profiles: map[string]config.Profile{
			"alpha": {DisplayName: "Alpha", ModelEndpoints: []string{"anthropic", "openai"}, GitHosts: []string{"github.com", "api.github.com"}},
			"beta":  {DisplayName: "beta", ModelEndpoints: []string{"openai"}, GitHosts: []string{"github.com"}},
			"gamma": {DisplayName: "gamma", ModelEndpoints: []string{"router"}, GitHosts: []string{"github.com"}},
		},
		Bindings: map[string]config.Binding{},
	}
	cfg.Multica.ServerURL = "https://multica.example.com"
	cfg.Multica.WorkspaceID = "ws-1"
	cfg.Multica.BridgeName = "Bridge"
	cfg.AX.Atespace = "ate"
	cfg.Credentials.Namespace = "creds"
	cfg.Credentials.ProviderNamespace = "ate-system"
	cfg.Credentials.ProviderDeployment = "k8s-credential-provider"
	return cfg
}

type fakeAX struct {
	err      error
	listed   []string
	pageSize []int32
}

func (f *fakeAX) ListTasks(_ context.Context, atespace string, pageSize int32, _ string) (*v1alpha1.ListTasksResponse, error) {
	f.listed = append(f.listed, atespace)
	f.pageSize = append(f.pageSize, pageSize)
	if f.err != nil {
		return nil, f.err
	}
	return &v1alpha1.ListTasksResponse{}, nil
}

type fakeCredentials struct {
	data    map[string]string // "ns/name/key" -> value
	secrets map[string]bool   // "ns/name"
	writes  int
	err     error
	// raceWrite runs at the start of EnsureSecretIfKeyAbsent, simulating a
	// concurrent write after provisionSecret's read.
	raceWrite func(ns, name, key string)
}

func newFakeCredentials() *fakeCredentials {
	return &fakeCredentials{data: map[string]string{}, secrets: map[string]bool{}}
}

func (f *fakeCredentials) put(ns, name, key, value string) {
	f.secrets[ns+"/"+name] = true
	f.data[ns+"/"+name+"/"+key] = value
}

func (f *fakeCredentials) value(ref egress.SecretRef) string {
	return f.data[ref.Namespace+"/"+ref.Secret+"/"+ref.Key]
}

func (f *fakeCredentials) EnsureSecret(_ context.Context, ns, name, key, value string) error {
	f.writes++
	f.put(ns, name, key, value)
	return nil
}

func (f *fakeCredentials) EnsureSecretIfKeyAbsent(_ context.Context, ns, name, key, value string) (string, bool, error) {
	if f.raceWrite != nil {
		f.raceWrite(ns, name, key)
	}
	if v, ok := f.data[ns+"/"+name+"/"+key]; ok {
		return v, true, nil
	}
	if f.err != nil {
		return "", false, f.err
	}
	f.writes++
	f.put(ns, name, key, value)
	return "", false, nil
}

func (f *fakeCredentials) GetSecretWithAnnotations(ctx context.Context, ns, name, key string) (string, map[string]string, error) {
	v, err := f.GetSecret(ctx, ns, name, key)
	return v, nil, err
}

func (f *fakeCredentials) GetSecret(_ context.Context, ns, name, key string) (string, error) {
	if v, ok := f.data[ns+"/"+name+"/"+key]; ok {
		return v, nil
	}
	if !f.secrets[ns+"/"+name] {
		return "", kube.ErrNotFound
	}
	return "", fmt.Errorf("kube: secret %s/%s missing key %q: %w", ns, name, key, kube.ErrSecretKeyMissing)
}

func (f *fakeCredentials) DeleteSecret(context.Context, string, string) error { return nil }

type fakePolicy struct {
	allowed   map[string][]string
	ensured   []string // "atespace/namespace"
	ensureErr error
}

func (f *fakePolicy) Allowed(_ context.Context, atespace string) ([]string, error) {
	namespaces, ok := f.allowed[atespace]
	if !ok {
		return nil, fmt.Errorf("namespace policy: %w", kube.ErrNotFound)
	}
	return namespaces, nil
}

func (f *fakePolicy) EnsureAllowed(_ context.Context, atespace, namespace string) error {
	f.ensured = append(f.ensured, atespace+"/"+namespace)
	if f.ensureErr != nil {
		return f.ensureErr
	}
	f.allowed[atespace] = append(f.allowed[atespace], namespace)
	return nil
}

type fakeMultica struct {
	registerCalls int
	registered    []identity.Host
	readable      int
	registerErr   error
	readableErr   error
}

// registeredRuntimes is the registered client; setup only lists its runtimes.
type registeredRuntimes struct {
	multicaclient.Client
	runtimes []multicaclient.RegisteredRuntime
}

func (r registeredRuntimes) Runtimes() []multicaclient.RegisteredRuntime { return r.runtimes }

func (f *fakeMultica) Register(_ context.Context, profiles []identity.Host) (multicaclient.Client, error) {
	f.registerCalls++
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	f.registered = append(f.registered, profiles...)
	var out []multicaclient.RegisteredRuntime
	for _, p := range profiles {
		for _, n := range p.Runtimes {
			out = append(out, multicaclient.RegisteredRuntime{ID: "rt-" + p.Profile + "-" + n.Provider, Profile: p.Profile, Harness: n.Harness, Provider: n.Provider})
		}
	}
	return registeredRuntimes{runtimes: out}, nil
}

func (f *fakeMultica) WorkspaceReadable(context.Context) error {
	f.readable++
	return f.readableErr
}

type fakeRestarter struct {
	restarted []string
	err       error
}

func (f *fakeRestarter) RestartDeployment(_ context.Context, namespace, name string) error {
	f.restarted = append(f.restarted, namespace+"/"+name)
	return f.err
}

type fixture struct {
	deps    Deps
	ax      *fakeAX
	creds   *fakeCredentials
	policy  *fakePolicy
	mc      *fakeMultica
	restart *fakeRestarter
}

func newFixture() *fixture {
	f := &fixture{
		ax:      &fakeAX{},
		creds:   newFakeCredentials(),
		policy:  &fakePolicy{allowed: map[string][]string{}},
		mc:      &fakeMultica{},
		restart: &fakeRestarter{},
	}
	f.deps = Deps{
		AX:          f.ax,
		Credentials: f.creds,
		Policy:      f.policy,
		Deployments: f.restart,
		Multica:     f.mc,
		Logger:      slog.New(slog.DiscardHandler),
	}
	return f
}

// provisioned makes the fixture look like a completed provision.
func (f *fixture) provisioned(cfg config.Config) *fixture {
	for _, ref := range credentialRefs(cfg) {
		f.creds.put(ref.Namespace, ref.Secret, ref.Key, "real-value")
	}
	f.policy.allowed[cfg.AX.Atespace] = []string{cfg.Credentials.Namespace}
	return f
}

func (f *fixture) provision(t *testing.T, cfg config.Config, dryRun bool) (Report, error) {
	t.Helper()
	return Provision(context.Background(), f.deps, cfg, dryRun)
}

func secretStatus(t *testing.T, report Report, secret string) SecretStatus {
	t.Helper()
	for _, s := range report.Secrets {
		if s.Name == secret {
			return s
		}
	}
	t.Fatalf("no status for secret %q", secret)
	return SecretStatus{}
}

func warnings(r Report) string { return strings.Join(r.Warnings, "\n") }

func TestProvisionCreatesPlaceholdersPolicyAndRegisters(t *testing.T) {
	cfg := setupConfig()
	f := newFixture()

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)

	require.True(t, report.AXOK)
	require.Equal(t, []string{"ate"}, f.ax.listed)
	require.Equal(t, []int32{1}, f.ax.pageSize)

	require.Len(t, report.Secrets, 7)
	require.Equal(t, 3, f.creds.writes, "only the required endpoint refs get placeholders")
	var missing int
	for _, s := range report.Secrets {
		if s.Action == SecretMissing {
			missing++
			continue
		}
		require.Equal(t, SecretStatus{Namespace: s.Namespace, Name: s.Name, Key: s.Key, Placeholder: true, Action: SecretCreated}, s)
		require.Equal(t, kube.PlaceholderSecretValue, f.creds.value(egress.SecretRef{Namespace: s.Namespace, Secret: s.Name, Key: s.Key}))
	}
	require.Equal(t, 4, missing, "optional git credentials are only reported")

	require.Equal(t, PolicyGrantedBySetup, report.NamespacePolicy)
	require.Equal(t, []string{"ate/creds"}, f.policy.ensured)

	require.Equal(t, 1, f.mc.registerCalls)
	require.Zero(t, f.mc.readable)
	require.Len(t, report.Runtimes, 6)
	require.True(t, report.WorkspaceOK)
	require.Contains(t, warnings(report), "placeholder")
	require.Equal(t, []string{"ate-system/k8s-credential-provider"}, f.restart.restarted)
}

func TestProvisionAlreadyProvisioned(t *testing.T) {
	cfg := setupConfig()
	f := newFixture().provisioned(cfg)

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	require.Zero(t, f.creds.writes)
	require.Equal(t, PolicyGranted, report.NamespacePolicy)
	require.Empty(t, f.policy.ensured, "an existing grant is not rewritten")
	require.Empty(t, report.Warnings)
	require.Len(t, report.Runtimes, 6)
}

func TestProvisionDryRunPerformsZeroWrites(t *testing.T) {
	cfg := setupConfig()
	f := newFixture().provisioned(cfg)

	report, err := f.provision(t, cfg, true)
	require.NoError(t, err)
	require.Zero(t, f.creds.writes)
	require.Empty(t, f.policy.ensured)
	require.Zero(t, f.mc.registerCalls, "a dry run never registers")
	require.Equal(t, 1, f.mc.readable)
	require.Equal(t, []string{"ate"}, f.ax.listed)

	for _, s := range report.Secrets {
		require.Equal(t, SecretVerified, s.Action)
	}
	require.Equal(t, PolicyGranted, report.NamespacePolicy)
	require.True(t, report.AXOK)
	require.True(t, report.WorkspaceOK)
	require.Empty(t, report.Runtimes)
	require.Empty(t, report.AgentUpdateLines)
}

func TestProvisionRestartsCredentialProviderAfterGrant(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restartErr  error
		wantWarning bool
	}{
		{"restarted", nil, false},
		{"restart denied", errors.New("forbidden"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := setupConfig()
			f := newFixture().provisioned(cfg)
			f.policy.allowed = map[string][]string{} // force the grant path
			f.restart.err = tc.restartErr

			report, err := f.provision(t, cfg, false)
			require.NoError(t, err)
			require.Equal(t, PolicyGrantedBySetup, report.NamespacePolicy)
			require.Equal(t, []string{"ate-system/k8s-credential-provider"}, f.restart.restarted)
			if tc.wantWarning {
				require.Contains(t, warnings(report), "restart deployment ate-system/k8s-credential-provider")
			} else {
				require.NotContains(t, warnings(report), "restart")
			}
		})
	}
}

func TestProvisionHardFailures(t *testing.T) {
	axDown := func(f *fixture) { f.ax.err = errors.New("connection refused") }
	tests := []struct {
		name    string
		dryRun  bool
		breakIt func(*fixture)
		want    string
	}{
		{"ax probe", false, axDown, "ax ListTasks"},
		{"ax probe dry run", true, axDown, "ax ListTasks"},
		{"placeholder write", false, func(f *fixture) { f.creds.err = errors.New("forbidden") }, "forbidden"},
		{"policy grant", false, func(f *fixture) { f.policy.ensureErr = errors.New("conflict") }, "grant namespace policy"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture()
			tc.breakIt(f)

			report, err := f.provision(t, setupConfig(), tc.dryRun)
			require.ErrorContains(t, err, tc.want)
			require.Len(t, report.Secrets, 7, "the report is populated even on failure")
			require.Zero(t, f.mc.registerCalls, "a runtime is never registered after a hard failure")
			require.Empty(t, report.Runtimes)
			if !tc.dryRun {
				require.Contains(t, warnings(report), "registration skipped")
			}
		})
	}
}

func TestProvisionRegisterFailure(t *testing.T) {
	cfg := setupConfig()
	f := newFixture().provisioned(cfg)
	f.mc.registerErr = errors.New("unauthorized")

	report, err := f.provision(t, cfg, false)
	require.ErrorContains(t, err, "register runtime: unauthorized")
	require.Empty(t, report.Runtimes)
	require.False(t, report.WorkspaceOK)
}

func TestCheckReportsEveryHardFailure(t *testing.T) {
	f := newFixture()
	f.mc.readableErr = errors.New("workspace unreadable")

	report, err := f.provision(t, setupConfig(), true)
	for _, want := range []string{"secret", "namespace policy", "workspace unreadable"} {
		require.ErrorContains(t, err, want)
	}
	require.ErrorIs(t, err, kube.ErrNotFound)
	for _, s := range report.Secrets {
		require.Equal(t, SecretMissing, s.Action)
		require.LessOrEqual(t, strings.Count(err.Error(), fmt.Sprintf("secret %s/%s key %q", s.Namespace, s.Name, s.Key)), 1, "named at most once")
	}
	require.Equal(t, PolicyMissing, report.NamespacePolicy)
	require.False(t, report.WorkspaceOK)
	require.Zero(t, f.creds.writes)
}

func TestCheckPolicyWithoutGrant(t *testing.T) {
	cfg := setupConfig()
	f := newFixture().provisioned(cfg)
	f.policy.allowed["ate"] = []string{"other"}

	report, err := f.provision(t, cfg, true)
	require.ErrorContains(t, err, `does not allow atespace "ate" to read namespace "creds"`)
	require.Equal(t, PolicyMissing, report.NamespacePolicy)
}

func TestCheckPlaceholderIsWarningOnly(t *testing.T) {
	cfg := setupConfig()
	f := newFixture().provisioned(cfg)
	ref := config.GitCredentialRef("creds", "alpha", "github.com")
	f.creds.put(ref.Namespace, ref.Secret, ref.Key, kube.PlaceholderSecretValue)

	report, err := f.provision(t, cfg, true)
	require.NoError(t, err)
	status := secretStatus(t, report, ref.Secret)
	require.True(t, status.Placeholder)
	require.Equal(t, SecretPlaceholder, status.Action)
	require.Contains(t, warnings(report), "still holds the setup placeholder")
}

func TestProvisionLeavesExistingSecretUntouched(t *testing.T) {
	f := newFixture()
	existing := config.GitCredentialRef("creds", "alpha", "github.com")
	f.creds.put(existing.Namespace, existing.Secret, existing.Key, "real-pat")

	report, err := f.provision(t, setupConfig(), false)
	require.NoError(t, err)
	require.Equal(t, "real-pat", f.creds.value(existing))
	require.Equal(t, SecretVerified, secretStatus(t, report, existing.Secret).Action)
}

// A Secret that exists without the key: a dry run reports it missing, a
// provision adds the key and keeps the Secret's other keys.
func TestProvisionMissingSecretKey(t *testing.T) {
	cfg := setupConfig()
	ref := config.EndpointCredentialRef("creds", "anthropic")
	for _, dryRun := range []bool{true, false} {
		f := newFixture().provisioned(cfg)
		delete(f.creds.data, ref.Namespace+"/"+ref.Secret+"/"+ref.Key)
		f.creds.put(ref.Namespace, ref.Secret, "other-key", "real-value")

		report, err := f.provision(t, cfg, dryRun)
		status := secretStatus(t, report, ref.Secret)
		if dryRun {
			require.ErrorIs(t, err, kube.ErrNotFound)
			require.Zero(t, f.creds.writes)
			require.Equal(t, SecretMissing, status.Action)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, SecretCreated, status.Action)
		require.Equal(t, kube.PlaceholderSecretValue, f.creds.value(ref))
		require.Equal(t, "real-value", f.creds.data[ref.Namespace+"/"+ref.Secret+"/other-key"])
	}
}

func TestProvisionPlaceholderDoesNotClobberConcurrentCredential(t *testing.T) {
	f := newFixture()
	ref := config.EndpointCredentialRef("creds", "anthropic")
	f.creds.raceWrite = func(ns, name, key string) { f.creds.put(ns, name, key, "real-pat") }

	report, err := f.provision(t, setupConfig(), false)
	require.NoError(t, err)
	require.Equal(t, "real-pat", f.creds.value(ref))
	status := secretStatus(t, report, ref.Secret)
	require.False(t, status.Placeholder)
	require.Equal(t, SecretVerified, status.Action)
	require.NotContains(t, warnings(report), "placeholder secret "+ref.Secret)
}

func TestProvisionAgentAndMCPCredentials(t *testing.T) {
	cfg := setupConfig()
	cfg.Bindings["agent-a"] = config.Binding{Credentials: []config.HostCredential{
		{Host: " API.Example.com "},
		{Host: "other.example.com", SecretName: "agent-other", SecretKey: "key"},
	}}
	p := cfg.Profiles["gamma"]
	p.MCPAuth = map[string]config.HostAuth{
		"mcp.example.com":   {},
		"tools.example.com": {SecretName: "Operator/Secret", SecretKey: "pat"},
	}
	cfg.Profiles["gamma"] = p
	f := newFixture()

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	for _, ref := range []egress.SecretRef{
		config.AgentCredentialRef("creds", "agent-a", "api.example.com"),
		config.MCPCredentialRef("creds", "gamma", "mcp.example.com"),
		{Namespace: "creds", Secret: config.SanitizeSecretName("Operator/Secret"), Key: "pat"},
		{Namespace: "creds", Secret: "agent-other", Key: "key"},
	} {
		require.Equal(t, SecretCreated, secretStatus(t, report, ref.Secret).Action, ref.Secret)
		require.Equal(t, kube.PlaceholderSecretValue, f.creds.value(ref))
	}
}

// Every referenced endpoint needs its Secret, even one no harness may use:
// the gateway carries its rule.
func TestProvisionEndpointCredentials(t *testing.T) {
	cfg := setupConfig()
	e := cfg.Endpoints["router"]
	e.Auth = config.EndpointAuth{SecretName: "shared-keys", SecretKey: "router"}
	cfg.Endpoints["router"] = e
	cfg.Endpoints["unused"] = config.ModelEndpoint{Type: agentapi.EndpointGoogle}
	cfg.Endpoints["gemini"] = config.ModelEndpoint{Type: agentapi.EndpointGoogle}
	alpha := cfg.Profiles["alpha"]
	alpha.ModelEndpoints = append(slices.Clone(alpha.ModelEndpoints), "gemini")
	alpha.Harnesses = []string{agentapi.HarnessClaudeCode}
	cfg.Profiles["alpha"] = alpha
	f := newFixture()

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	var got []egress.SecretRef
	for _, s := range report.Secrets {
		if s.Action == SecretCreated {
			got = append(got, egress.SecretRef{Namespace: s.Namespace, Secret: s.Name, Key: s.Key})
		}
	}
	require.Equal(t, []egress.SecretRef{
		config.EndpointCredentialRef("creds", "anthropic"),
		config.EndpointCredentialRef("creds", "gemini"),
		config.EndpointCredentialRef("creds", "openai"),
		{Namespace: "creds", Secret: "shared-keys", Key: "router"},
	}, got)
}

func TestProvisionRegistersRuntimePerHarness(t *testing.T) {
	cfg := setupConfig()
	f := newFixture()

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	require.Len(t, f.mc.registered, 3)
	require.Equal(t, "Alpha", f.mc.registered[0].DeviceName)
	require.Equal(t, []multicaclient.RegisteredRuntime{
		{ID: "rt-alpha-claude", Profile: "alpha", Harness: agentapi.HarnessClaudeCode, Provider: "claude"},
		{ID: "rt-alpha-codex", Profile: "alpha", Harness: agentapi.HarnessCodex, Provider: "codex"},
		{ID: "rt-alpha-opencode", Profile: "alpha", Harness: agentapi.HarnessOpenCode, Provider: "opencode"},
		{ID: "rt-beta-codex", Profile: "beta", Harness: agentapi.HarnessCodex, Provider: "codex"},
		{ID: "rt-beta-opencode", Profile: "beta", Harness: agentapi.HarnessOpenCode, Provider: "opencode"},
		{ID: "rt-gamma-opencode", Profile: "gamma", Harness: agentapi.HarnessOpenCode, Provider: "opencode"},
	}, report.Runtimes)
	require.Equal(t, []string{
		"bind agents in Multica to the runtime of their profile and harness:",
		"  profile alpha, Claude Code: multica agent update <agent-id> --runtime-id rt-alpha-claude",
		"  profile alpha, Codex: multica agent update <agent-id> --runtime-id rt-alpha-codex",
		"  profile alpha, OpenCode: multica agent update <agent-id> --runtime-id rt-alpha-opencode",
		"  profile beta, Codex: multica agent update <agent-id> --runtime-id rt-beta-codex",
		"  profile beta, OpenCode: multica agent update <agent-id> --runtime-id rt-beta-opencode",
		"  profile gamma, OpenCode: multica agent update <agent-id> --runtime-id rt-gamma-opencode",
	}, report.AgentUpdateLines)
}
