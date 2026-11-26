package setup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// setupConfig has six credential refs: four optional git refs (alpha has two
// hosts, beta and gamma one each) and two required model refs (alpha, beta).
func setupConfig() config.Config {
	cfg := config.Config{
		Profiles: map[string]config.Profile{
			"alpha": {Model: "model-a", ModelProvider: "anthropic", GitHosts: []string{"github.com", "api.github.com"}},
			"beta":  {Model: "model-b", ModelProvider: "openai", GitHosts: []string{"github.com"}},
			"gamma": {Model: "model-c", GitHosts: []string{"github.com"}},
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

func (f *fakeCredentials) value(ref kube.CredentialRef) string {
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
	registered  []multicaclient.RegisterRequest
	native      []multicaclient.NativeRuntime
	readable    int
	registerErr error
	readableErr error
}

func (f *fakeMultica) RegisterNative(_ context.Context, req multicaclient.RegisterRequest, runtimes []multicaclient.NativeRuntime) ([]multicaclient.RegisteredRuntime, error) {
	f.registered = append(f.registered, req)
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	f.native = append(f.native, runtimes...)
	var out []multicaclient.RegisteredRuntime
	for _, n := range runtimes {
		out = append(out, multicaclient.RegisteredRuntime{ID: "rt-" + n.Profile, Profile: n.Profile, Provider: n.Provider})
	}
	return out, nil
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
	deps     Deps
	password string
	ax       *fakeAX
	creds    *fakeCredentials
	policy   *fakePolicy
	mc       *fakeMultica
}

func newFixture(password string) *fixture {
	f := &fixture{
		password: password,
		ax:       &fakeAX{},
		creds:    newFakeCredentials(),
		policy:   &fakePolicy{allowed: map[string][]string{}},
		mc:       &fakeMultica{},
	}
	f.deps = Deps{
		AX:          f.ax,
		Credentials: f.creds,
		Policy:      f.policy,
		Multica:     f.mc,
	}
	return f
}

// provisioned makes the fixture look like a completed provision.
func (f *fixture) provisioned(cfg config.Config) *fixture {
	for name, p := range cfg.Profiles {
		for _, host := range p.GitHosts {
			ref := kube.GitCredentialRef(cfg.Credentials.Namespace, name, host)
			f.creds.put(ref.Namespace, ref.Secret, ref.Key, "real-value")
		}
		if p.ModelHost() != "" {
			ref := kube.ModelCredentialRef(cfg.Credentials.Namespace, name)
			f.creds.put(ref.Namespace, ref.Secret, ref.Key, "real-value")
		}
	}
	f.policy.allowed[cfg.AX.Atespace] = []string{cfg.Credentials.Namespace}
	return f
}

// provision runs Provision with the fixture's agent server password, which
// config.Load takes from MULTICA_AGENT_SERVER_PASSWORD.
func (f *fixture) provision(t *testing.T, cfg config.Config, dryRun bool) (Report, error) {
	t.Helper()
	cfg.AgentServerPassword = f.password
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

func TestProvisionRequiresCollaborators(t *testing.T) {
	for _, tc := range []struct {
		drop func(*Deps)
		want string
	}{
		{func(d *Deps) { d.AX = nil }, "ax client is required"},
		{func(d *Deps) { d.Credentials = nil }, "credentials are required"},
		{func(d *Deps) { d.Policy = nil }, "namespace policy is required"},
		{func(d *Deps) { d.Multica = nil }, "multica client is required"},
	} {
		f := newFixture("pw")
		tc.drop(&f.deps)
		_, err := f.provision(t, setupConfig(), true)
		require.ErrorContains(t, err, tc.want)
	}
}

func TestProvisionCreatesPlaceholdersPolicyAndRegisters(t *testing.T) {
	cfg := setupConfig()
	f := newFixture("pw")

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)

	require.True(t, report.AXOK)
	require.Equal(t, []string{"ate"}, f.ax.listed)
	require.Equal(t, []int32{1}, f.ax.pageSize)

	require.Len(t, report.Secrets, 6)
	require.Equal(t, 2, f.creds.writes, "only the required model refs get placeholders")
	var missing int
	for _, s := range report.Secrets {
		if s.Action == "missing" {
			missing++
			require.False(t, s.Present)
			continue
		}
		require.Equal(t, SecretStatus{Namespace: s.Namespace, Name: s.Name, Key: s.Key, Present: true, Placeholder: true, Action: "created"}, s)
		require.Equal(t, kube.PlaceholderSecretValue, f.creds.value(kube.CredentialRef{Namespace: s.Namespace, Secret: s.Name, Key: s.Key}))
	}
	require.Equal(t, 4, missing, "optional git credentials are only reported")

	require.Equal(t, NamespacePolicyStatus{Granted: true, Action: "granted-by-setup"}, report.NamespacePolicy)
	require.Equal(t, []string{"ate/creds"}, f.policy.ensured)

	require.Equal(t, []multicaclient.RegisterRequest{{WorkspaceID: "ws-1", DeviceName: "Bridge"}}, f.mc.registered)
	require.Zero(t, f.mc.readable)
	require.Len(t, report.Runtimes, 3)
	require.True(t, report.WorkspaceOK)
	require.Contains(t, warnings(report), "placeholder")
	require.Contains(t, warnings(report), "restart deployment")
}

func TestProvisionAlreadyProvisioned(t *testing.T) {
	cfg := setupConfig()
	f := newFixture("pw").provisioned(cfg)

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	require.Zero(t, f.creds.writes)
	require.Equal(t, NamespacePolicyStatus{Granted: true, Action: "granted"}, report.NamespacePolicy)
	require.Empty(t, f.policy.ensured, "an existing grant is not rewritten")
	require.Empty(t, report.Warnings)
	require.Len(t, report.Runtimes, 3)
}

func TestProvisionDryRunPerformsZeroWrites(t *testing.T) {
	cfg := setupConfig()
	f := newFixture("pw").provisioned(cfg)

	report, err := f.provision(t, cfg, true)
	require.NoError(t, err)
	require.Zero(t, f.creds.writes)
	require.Empty(t, f.policy.ensured)
	require.Empty(t, f.mc.registered, "a dry run never registers")
	require.Equal(t, 1, f.mc.readable)
	require.Equal(t, []string{"ate"}, f.ax.listed)

	for _, s := range report.Secrets {
		require.Equal(t, "verified", s.Action)
	}
	require.Equal(t, NamespacePolicyStatus{Granted: true, Action: "granted"}, report.NamespacePolicy)
	require.True(t, report.AXOK)
	require.True(t, report.WorkspaceOK)
	require.Empty(t, report.Runtimes)
	require.Empty(t, report.AgentUpdateLines)
}

func TestProvisionRestartsCredentialProviderAfterGrant(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restarter   *fakeRestarter
		wantWarning bool
	}{
		{"restarted", &fakeRestarter{}, false},
		{"restart denied", &fakeRestarter{err: errors.New("forbidden")}, true},
		{"no restarter", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := setupConfig()
			f := newFixture("pw").provisioned(cfg)
			f.policy.allowed = map[string][]string{} // force the grant path
			if tc.restarter != nil {
				f.deps.Deployments = tc.restarter
			}

			report, err := f.provision(t, cfg, false)
			require.NoError(t, err)
			require.Equal(t, "granted-by-setup", report.NamespacePolicy.Action)
			if tc.restarter != nil {
				require.Equal(t, []string{"ate-system/k8s-credential-provider"}, tc.restarter.restarted)
			}
			if tc.wantWarning {
				require.Contains(t, warnings(report), "restart deployment ate-system/k8s-credential-provider")
			} else {
				require.NotContains(t, warnings(report), "restart")
			}
		})
	}
}

func TestProvisionHardFailures(t *testing.T) {
	noPassword := func(f *fixture) { f.password = "" }
	axDown := func(f *fixture) { f.ax.err = errors.New("connection refused") }
	tests := []struct {
		name    string
		dryRun  bool
		breakIt func(*fixture)
		want    string
	}{
		{"ax probe", false, axDown, "ax ListTasks"},
		{"ax probe dry run", true, axDown, "ax ListTasks"},
		{"no server password", false, noPassword, "MULTICA_AGENT_SERVER_PASSWORD must be set"},
		{"no server password dry run", true, noPassword, "MULTICA_AGENT_SERVER_PASSWORD must be set"},
		{"placeholder write", false, func(f *fixture) { f.creds.err = errors.New("forbidden") }, "forbidden"},
		{"policy grant", false, func(f *fixture) { f.policy.ensureErr = errors.New("conflict") }, "grant namespace policy"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture("pw")
			tc.breakIt(f)

			report, err := f.provision(t, setupConfig(), tc.dryRun)
			require.ErrorContains(t, err, tc.want)
			require.Len(t, report.Secrets, 6, "the report is populated even on failure")
			require.Empty(t, f.mc.registered, "a runtime is never registered after a hard failure")
			require.Empty(t, report.Runtimes)
			if !tc.dryRun {
				require.Contains(t, warnings(report), "registration skipped")
			}
		})
	}
}

func TestProvisionRegisterFailure(t *testing.T) {
	cfg := setupConfig()
	f := newFixture("pw").provisioned(cfg)
	f.mc.registerErr = errors.New("unauthorized")

	report, err := f.provision(t, cfg, false)
	require.ErrorContains(t, err, "register runtime: unauthorized")
	require.Empty(t, report.Runtimes)
	require.False(t, report.WorkspaceOK)
}

func TestCheckReportsEveryHardFailure(t *testing.T) {
	f := newFixture("")
	f.mc.readableErr = errors.New("workspace unreadable")

	report, err := f.provision(t, setupConfig(), true)
	for _, want := range []string{"MULTICA_AGENT_SERVER_PASSWORD", "secret", "namespace policy", "workspace unreadable"} {
		require.ErrorContains(t, err, want)
	}
	require.ErrorIs(t, err, kube.ErrNotFound)
	for _, s := range report.Secrets {
		require.Equal(t, "missing", s.Action)
	}
	require.False(t, report.NamespacePolicy.Granted)
	require.False(t, report.WorkspaceOK)
	require.Zero(t, f.creds.writes)
}

func TestCheckPolicyWithoutGrant(t *testing.T) {
	cfg := setupConfig()
	f := newFixture("pw").provisioned(cfg)
	f.policy.allowed["ate"] = []string{"other"}

	report, err := f.provision(t, cfg, true)
	require.ErrorContains(t, err, `does not allow atespace "ate" to read namespace "creds"`)
	require.Equal(t, "missing", report.NamespacePolicy.Action)
}

func TestCheckPlaceholderIsWarningOnly(t *testing.T) {
	cfg := setupConfig()
	f := newFixture("pw").provisioned(cfg)
	ref := kube.GitCredentialRef("creds", "alpha", "github.com")
	f.creds.put(ref.Namespace, ref.Secret, ref.Key, kube.PlaceholderSecretValue)

	report, err := f.provision(t, cfg, true)
	require.NoError(t, err)
	status := secretStatus(t, report, ref.Secret)
	require.True(t, status.Present)
	require.True(t, status.Placeholder)
	require.Equal(t, "placeholder", status.Action)
	require.Contains(t, warnings(report), "still holds the setup placeholder")
}

func TestProvisionLeavesExistingSecretUntouched(t *testing.T) {
	f := newFixture("pw")
	existing := kube.GitCredentialRef("creds", "alpha", "github.com")
	f.creds.put(existing.Namespace, existing.Secret, existing.Key, "real-pat")

	report, err := f.provision(t, setupConfig(), false)
	require.NoError(t, err)
	require.Equal(t, "real-pat", f.creds.value(existing))
	require.Equal(t, "verified", secretStatus(t, report, existing.Secret).Action)
}

// A Secret that exists without the key: a dry run reports it missing, a
// provision adds the key and keeps the Secret's other keys.
func TestProvisionMissingSecretKey(t *testing.T) {
	cfg := setupConfig()
	ref := kube.ModelCredentialRef("creds", "alpha")
	for _, dryRun := range []bool{true, false} {
		f := newFixture("pw").provisioned(cfg)
		delete(f.creds.data, ref.Namespace+"/"+ref.Secret+"/"+ref.Key)
		f.creds.put(ref.Namespace, ref.Secret, "other-key", "real-value")

		report, err := f.provision(t, cfg, dryRun)
		status := secretStatus(t, report, ref.Secret)
		if dryRun {
			require.ErrorIs(t, err, kube.ErrNotFound)
			require.Zero(t, f.creds.writes)
			require.False(t, status.Present)
			require.Equal(t, "missing", status.Action)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, "created", status.Action)
		require.Equal(t, kube.PlaceholderSecretValue, f.creds.value(ref))
		require.Equal(t, "real-value", f.creds.data[ref.Namespace+"/"+ref.Secret+"/other-key"])
	}
}

func TestProvisionPlaceholderDoesNotClobberConcurrentCredential(t *testing.T) {
	f := newFixture("pw")
	ref := kube.ModelCredentialRef("creds", "alpha")
	f.creds.raceWrite = func(ns, name, key string) { f.creds.put(ns, name, key, "real-pat") }

	report, err := f.provision(t, setupConfig(), false)
	require.NoError(t, err)
	require.Equal(t, "real-pat", f.creds.value(ref))
	status := secretStatus(t, report, ref.Secret)
	require.True(t, status.Present)
	require.False(t, status.Placeholder)
	require.Equal(t, "verified", status.Action)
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
	f := newFixture("pw")

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	for _, ref := range []kube.CredentialRef{
		kube.AgentCredentialRef("creds", "agent-a", "api.example.com"),
		kube.MCPCredentialRef("creds", "gamma", "mcp.example.com"),
		{Namespace: "creds", Secret: kube.SanitizeSecretName("Operator/Secret"), Key: "pat"},
		{Namespace: "creds", Secret: "agent-other", Key: "key"},
	} {
		require.Equal(t, "created", secretStatus(t, report, ref.Secret).Action, ref.Secret)
		require.Equal(t, kube.PlaceholderSecretValue, f.creds.value(ref))
	}
}

func TestCheckUnknownModelProviderIsHardError(t *testing.T) {
	cfg := setupConfig()
	p := cfg.Profiles["gamma"]
	p.ModelProvider = "unknownvendor"
	cfg.Profiles["gamma"] = p

	_, err := newFixture("pw").provision(t, cfg, true)
	require.ErrorContains(t, err, `profile "gamma": model provider "unknownvendor" has no known host`)
}

// Each profile registers its own runtime, and the report lists the command
// binding an agent to each.
func TestProvisionRegistersRuntimePerProfile(t *testing.T) {
	cfg := setupConfig()
	cfg.Profiles["delta"] = config.Profile{Model: "model-d", Harness: config.HarnessCodex, GitHosts: []string{}}
	f := newFixture("pw")

	report, err := f.provision(t, cfg, false)
	require.NoError(t, err)
	require.Equal(t, []multicaclient.RegisteredRuntime{
		{ID: "rt-alpha", Profile: "alpha", Provider: "opencode"},
		{ID: "rt-beta", Profile: "beta", Provider: "opencode"},
		{ID: "rt-delta", Profile: "delta", Provider: "codex"},
		{ID: "rt-gamma", Profile: "gamma", Provider: "opencode"},
	}, report.Runtimes)
	require.Equal(t, "Codex (AX, delta)", f.mc.native[2].Name)
	require.Equal(t, []string{
		"bind agents in Multica to the runtime of their profile:",
		"  profile alpha: multica agent update <agent-id> --runtime-id rt-alpha",
		"  profile beta: multica agent update <agent-id> --runtime-id rt-beta",
		"  profile delta: multica agent update <agent-id> --runtime-id rt-delta",
		"  profile gamma: multica agent update <agent-id> --runtime-id rt-gamma",
	}, report.AgentUpdateLines)
}
