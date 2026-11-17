package setup

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

const goodImage = "ghcr.io/multica-ai/multica-substrate-actor-opencode:test@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func setupConfig() config.Config {
	cfg := config.Config{
		Profiles: map[string]config.Profile{
			"alpha": {
				ActorTemplate: "tmpl-a",
				Model:         "model-a",
				ModelProvider: "anthropic",
				GitHosts:      []string{"github.com", "api.github.com"},
			},
			"beta": {
				ActorTemplate: "tmpl-a", // shared with alpha: one template, two report rows
				Model:         "model-b",
				ModelProvider: "openai",
				GitHosts:      []string{"github.com"},
			},
			"gamma": {
				ActorTemplate: "tmpl-b",
				Model:         "model-c",
				GitHosts:      []string{"github.com"},
			},
		},
		DefaultProfile: "alpha",
	}
	cfg.Multica.ServerURL = "https://multica.example.com"
	cfg.Multica.WorkspaceID = "ws-1"
	cfg.Multica.BridgeName = "Bridge"
	cfg.Substrate.Atespace = "ate"
	cfg.Substrate.CredentialNamespace = "creds"
	cfg.Substrate.CredentialProviderNamespace = "ate-system"
	cfg.Substrate.CredentialProviderDeployment = "k8s-credential-provider"
	cfg.Substrate.ActorImage = goodImage
	cfg.Substrate.ActorMemoryMB = 4096
	cfg.Substrate.ActorCPUMillis = 2000
	cfg.Substrate.SnapshotFidelity = "MEMORY"
	cfg.Bindings = map[string]config.Binding{
		"agent-b": {Profile: "gamma"},
		"agent-a": {Profile: "alpha"},
	}
	return cfg
}

func expectedSpec(cfg config.Config, name, password string) substrate.TemplateSpec {
	specCfg := cfg
	specCfg.OpenCodeServerPassword = password
	spec, _, err := substrate.ActorTemplateSpec(specCfg, name)
	if err != nil {
		panic(err)
	}
	return spec
}

type fakeSubstrate struct {
	mu            sync.Mutex
	templates     map[string]substrate.TemplateSpec
	ensureCalls   []string
	checkCalls    []string
	atespaceCalls []string
	ensureErr     error
	checkErr      error
	atespaceErr   error
}

func newFakeSubstrate() *fakeSubstrate {
	return &fakeSubstrate{templates: map[string]substrate.TemplateSpec{}}
}

func (f *fakeSubstrate) EnsureAtespace(_ context.Context, atespace string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.atespaceCalls = append(f.atespaceCalls, atespace)
	if f.atespaceErr != nil {
		return f.atespaceErr
	}
	return nil
}

func (f *fakeSubstrate) atespaceSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.atespaceCalls...)
}

func (f *fakeSubstrate) EnsureTemplate(_ context.Context, spec substrate.TemplateSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureCalls = append(f.ensureCalls, spec.Name)
	if f.ensureErr != nil {
		return f.ensureErr
	}
	f.templates[spec.Name] = spec
	return nil
}

func (f *fakeSubstrate) CheckTemplate(_ context.Context, spec substrate.TemplateSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checkCalls = append(f.checkCalls, spec.Name)
	if f.checkErr != nil {
		return f.checkErr
	}
	existing, ok := f.templates[spec.Name]
	if !ok {
		return fmt.Errorf("substrate: CheckTemplate %q: %w", spec.Name, substrate.ErrNotFound)
	}
	if !reflect.DeepEqual(existing, spec) {
		return &substrate.ErrTemplateDrift{Name: spec.Name, Fields: []string{"spec"}}
	}
	return nil
}

func (f *fakeSubstrate) ensureSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ensureCalls...)
}

type fakeCredentials struct {
	mu      sync.Mutex
	data    map[string]string
	secrets map[string]bool
	writes  int
	err     error
	// raceWrite, when set, runs inside EnsureSecretIfKeyAbsent just before it
	// checks the key, simulating a concurrent credential write after
	// provisionSecret's read.
	raceWrite func(ns, name, key string)
}

func newFakeCredentials() *fakeCredentials {
	return &fakeCredentials{data: map[string]string{}, secrets: map[string]bool{}}
}

func (f *fakeCredentials) key(ns, name, key string) string { return ns + "/" + name + "/" + key }

func (f *fakeCredentials) secretKey(ns, name string) string { return ns + "/" + name }

func (f *fakeCredentials) EnsureSecret(_ context.Context, ns, name, key, value string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.writes++
	f.secrets[f.secretKey(ns, name)] = true
	f.data[f.key(ns, name, key)] = value
	return nil
}

func (f *fakeCredentials) EnsureSecretIfKeyAbsent(_ context.Context, ns, name, key, value string) (string, bool, error) {
	if f.raceWrite != nil {
		f.raceWrite(ns, name, key)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.data[f.key(ns, name, key)]; ok {
		return v, true, nil
	}
	if f.err != nil {
		return "", false, f.err
	}
	f.writes++
	f.secrets[f.secretKey(ns, name)] = true
	f.data[f.key(ns, name, key)] = value
	return "", false, nil
}

func (f *fakeCredentials) GetSecret(_ context.Context, ns, name, key string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.data[f.key(ns, name, key)]; ok {
		return v, nil
	}
	if !f.secrets[f.secretKey(ns, name)] {
		return "", substrate.ErrNotFound
	}
	return "", fmt.Errorf("substrate: secret %s/%s missing key %q: %w", ns, name, key, substrate.ErrSecretKeyMissing)
}

func (f *fakeCredentials) DeleteSecret(_ context.Context, _, _ string) error { return nil }

func (f *fakeCredentials) put(ns, name, key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.secrets[f.secretKey(ns, name)] = true
	f.data[f.key(ns, name, key)] = value
}

func (f *fakeCredentials) value(ns, name, key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.data[f.key(ns, name, key)]
	return v, ok
}

func (f *fakeCredentials) writeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes
}

type fakePolicy struct {
	mu           sync.Mutex
	allowed      map[string][]string
	allowedN     int
	ensureN      int
	allowedErr   error
	ensureErr    error
	lastAtespace string
	lastNS       string
}

func newFakePolicy() *fakePolicy { return &fakePolicy{allowed: map[string][]string{}} }

func (f *fakePolicy) Allowed(_ context.Context, atespace string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allowedN++
	if f.allowedErr != nil {
		return nil, f.allowedErr
	}
	namespaces, ok := f.allowed[atespace]
	if !ok {
		return nil, fmt.Errorf("substrate: namespace policy: %w", substrate.ErrNotFound)
	}
	return append([]string(nil), namespaces...), nil
}

func (f *fakePolicy) EnsureAllowed(_ context.Context, atespace, namespace string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureN++
	f.lastAtespace = atespace
	f.lastNS = namespace
	if f.ensureErr != nil {
		return f.ensureErr
	}
	f.allowed[atespace] = append(f.allowed[atespace], namespace)
	return nil
}

func (f *fakePolicy) grant(atespace, namespace string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allowed[atespace] = append(f.allowed[atespace], namespace)
}

func (f *fakePolicy) ensureCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ensureN
}

type fakeMultica struct {
	mu          sync.Mutex
	registerN   int
	readableN   int
	registerReq multicaclient.RegisterRequest
	registerID  string
	registerErr error
	readableErr error
}

func (f *fakeMultica) Register(_ context.Context, req multicaclient.RegisterRequest) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerN++
	f.registerReq = req
	if f.registerErr != nil {
		return "", f.registerErr
	}
	return f.registerID, nil
}

func (f *fakeMultica) WorkspaceReadable(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readableN++
	return f.readableErr
}

func (f *fakeMultica) counts() (register, readable int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.registerN, f.readableN
}

func fullDeps(password string) (Deps, *fakeSubstrate, *fakeCredentials, *fakePolicy, *fakeMultica) {
	sub := newFakeSubstrate()
	creds := newFakeCredentials()
	policy := newFakePolicy()
	mc := &fakeMultica{registerID: "rt-1"}
	deps := Deps{
		Substrate:   sub,
		Credentials: creds,
		Policy:      policy,
		Multica:     mc,
		Getenv:      func(string) string { return password },
	}
	return deps, sub, creds, policy, mc
}

// fakeRestarter records deployment restarts; restartErr fails every call.
type fakeRestarter struct {
	mu  sync.Mutex
	got []string
	err error
}

func (f *fakeRestarter) RestartDeployment(_ context.Context, namespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, namespace+"/"+name)
	return f.err
}

// A namespace-policy grant reloads the provider: setup restarts the
// credential-provider Deployment itself when the RBAC allows it.
func TestProvisionRestartsCredentialProviderAfterGrant(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, _ := fullDeps("actor-password")
	restarter := &fakeRestarter{}
	deps.Deployments = restarter
	populate(cfg, sub, creds, policy, "actor-password")
	policy.mu.Lock()
	policy.allowed = map[string][]string{} // force the grant path
	policy.mu.Unlock()

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)
	require.Equal(t, "granted-by-setup", report.NamespacePolicy.Action)
	require.Equal(t, []string{cfg.Substrate.CredentialProviderNamespace + "/" + cfg.Substrate.CredentialProviderDeployment}, restarter.got)
	require.NotContains(t, strings.Join(report.Warnings, "\n"), "restart")
}

// A failed or denied restart leaves the manual instruction in the warnings.
func TestProvisionFailedProviderRestartWarns(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, _ := fullDeps("actor-password")
	deps.Deployments = &fakeRestarter{err: errors.New("forbidden")}
	populate(cfg, sub, creds, policy, "actor-password")
	policy.mu.Lock()
	policy.allowed = map[string][]string{} // force the grant path
	policy.mu.Unlock()

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)
	require.Equal(t, "granted-by-setup", report.NamespacePolicy.Action)
	require.Contains(t, strings.Join(report.Warnings, "\n"), "restart deployment "+cfg.Substrate.CredentialProviderNamespace)

	// No restarter wired: the manual instruction stands (fresh policy, not
	// pre-granted, so the grant path runs).
	deps, sub, creds, _, _ = fullDeps("actor-password")
	for _, base := range []string{"tmpl-a", "tmpl-b"} {
		spec := expectedSpec(cfg, base, "actor-password")
		sub.templates[spec.Name] = spec
	}
	for _, ref := range neededRefs(cfg) {
		creds.put(ref.Namespace, ref.Secret, ref.Key, "real-value")
	}
	report, err = Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)
	require.Contains(t, strings.Join(report.Warnings, "\n"), "restart deployment "+cfg.Substrate.CredentialProviderNamespace)
}

// Makes deps look like a completed provision (for dry-run checks).
func populate(cfg config.Config, sub *fakeSubstrate, creds *fakeCredentials, policy *fakePolicy, password string) {
	for _, base := range []string{"tmpl-a", "tmpl-b"} {
		spec := expectedSpec(cfg, base, password)
		sub.templates[spec.Name] = spec
	}
	for _, ref := range neededRefs(cfg) {
		creds.put(ref.Namespace, ref.Secret, ref.Key, "real-value")
	}
	policy.grant(cfg.Substrate.Atespace, cfg.Substrate.CredentialNamespace)
}

func neededRefs(cfg config.Config) []substrate.CredentialRef {
	var refs []substrate.CredentialRef
	for name, p := range cfg.Profiles {
		for _, host := range p.GitHosts {
			refs = append(refs, substrate.GitCredentialRef(cfg.Substrate.CredentialNamespace, name, host))
		}
		if p.ModelProvider != "" && substrate.ModelHost(p) != "" {
			refs = append(refs, substrate.ModelCredentialRef(cfg.Substrate.CredentialNamespace, name))
		}
	}
	return refs
}

func secretStatus(report Report, secret string) (SecretStatus, bool) {
	for _, s := range report.Secrets {
		if s.Name == secret {
			return s, true
		}
	}
	return SecretStatus{}, false
}

func TestProvisionEnsuresDistinctTemplatesAndPlaceholders(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, mc := fullDeps("actor-password")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)

	// One EnsureTemplate per distinct profile template, reported per profile.
	require.Equal(t, []string{"ate"}, sub.atespaceSnapshot())
	require.Equal(t, []string{expectedSpec(cfg, "tmpl-a", "actor-password").Name, expectedSpec(cfg, "tmpl-b", "actor-password").Name}, sub.ensureSnapshot())
	require.Len(t, report.Templates, 3)
	actions := map[string]string{}
	for _, ts := range report.Templates {
		actions[ts.Profile] = ts.Action
		require.Equal(t, "created", ts.Action)
	}
	require.Equal(t, expectedSpec(cfg, "tmpl-a", "actor-password").Name, report.Templates[0].Name)

	spec := sub.templates[expectedSpec(cfg, "tmpl-a", "actor-password").Name]
	require.Equal(t, expectedSpec(cfg, "tmpl-a", "actor-password"), spec)
	require.True(t, spec.MountTrustBundle)
	require.Equal(t, "MEMORY", spec.SnapshotFidelity)
	require.Empty(t, spec.Command)
	require.Empty(t, spec.Args)
	require.Equal(t, "actor-password", spec.Env["OPENCODE_SERVER_PASSWORD"])

	// Git secrets are optional and only reported; model secrets are
	// placeholder-only, one per distinct ref.
	require.Len(t, report.Secrets, 6)
	require.Equal(t, 2, creds.writeCount())
	gitMissing := 0
	for _, s := range report.Secrets {
		if s.Action == "missing" {
			gitMissing++
			require.False(t, s.Present)
			continue
		}
		require.True(t, s.Present)
		require.True(t, s.Placeholder)
		require.Equal(t, "created", s.Action)
		v, ok := creds.value(s.Namespace, s.Name, s.Key)
		require.True(t, ok)
		require.Equal(t, substrate.PlaceholderSecretValue, v)
	}
	require.Equal(t, 4, gitMissing, "every git credential is reported missing")

	require.True(t, report.NamespacePolicy.Granted)
	require.Equal(t, "granted-by-setup", report.NamespacePolicy.Action)
	require.Equal(t, 1, policy.ensureCount())
	require.Equal(t, "ate", policy.lastAtespace)
	require.Equal(t, "creds", policy.lastNS)

	regN, readN := mc.counts()
	require.Equal(t, 1, regN)
	require.Equal(t, 0, readN, "provision registers but does not need the read-only check")
	require.Equal(t, multicaclient.RegisterRequest{WorkspaceID: "ws-1", DeviceName: "Bridge"}, mc.registerReq)
	require.Equal(t, "rt-1", report.RuntimeID)
	require.True(t, report.WorkspaceOK)
	require.True(t, report.AteapiOK)
	require.Equal(t, []string{
		"multica agent update agent-a --runtime-id rt-1",
		"multica agent update agent-b --runtime-id rt-1",
	}, report.AgentUpdateLines)

	require.NotEmpty(t, report.Warnings)
	require.Contains(t, strings.Join(report.Warnings, "\n"), "placeholder")
	require.Contains(t, strings.Join(report.Warnings, "\n"), "restart")
}

func TestProvisionEnsureAtespaceErrorIsCollected(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, _, _ := fullDeps("")
	sub.atespaceErr = errors.New("permission denied")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.ErrorContains(t, err, "ensure atespace")
	require.ErrorContains(t, err, "permission denied")

	// The sweep continues so one report shows every failure.
	require.Equal(t, []string{"ate"}, sub.atespaceSnapshot())
	require.NotEmpty(t, sub.ensureSnapshot())
	require.Equal(t, 2, creds.writeCount())
	require.Empty(t, report.RuntimeID)
	require.Contains(t, strings.Join(report.Warnings, "\n"), "registration skipped")
}

func TestProvisionLeavesExistingSecretUntouched(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, _, _ := fullDeps("actor-password")
	existing := substrate.GitCredentialRef("creds", "alpha", "github.com")
	creds.put(existing.Namespace, existing.Secret, existing.Key, "real-pat")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)

	v, ok := creds.value(existing.Namespace, existing.Secret, existing.Key)
	require.True(t, ok)
	require.Equal(t, "real-pat", v, "a real secret is never overwritten")
	require.Equal(t, 2, creds.writeCount())

	status, found := secretStatus(report, existing.Secret)
	require.True(t, found)
	require.False(t, status.Placeholder)
	require.Equal(t, "verified", status.Action)

	// The template env carries the required password.
	require.Equal(t, "actor-password", sub.templates[expectedSpec(cfg, "tmpl-a", "actor-password").Name].Env["OPENCODE_SERVER_PASSWORD"])
}

func TestProvisionDryRunPerformsZeroWrites(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, mc := fullDeps("actor-password")
	populate(cfg, sub, creds, policy, "actor-password")

	report, err := Provision(context.Background(), deps, cfg, true)
	require.NoError(t, err)

	require.Empty(t, sub.ensureSnapshot(), "dry run never ensures templates")
	require.Empty(t, sub.atespaceSnapshot(), "dry run never creates the atespace")
	require.Zero(t, creds.writeCount())
	require.Zero(t, policy.ensureCount())
	regN, readN := mc.counts()
	require.Zero(t, regN, "dry run never registers")
	require.Equal(t, 1, readN)

	for _, ts := range report.Templates {
		require.Equal(t, "verified", ts.Action)
	}
	for _, s := range report.Secrets {
		require.Equal(t, "verified", s.Action)
	}
	require.True(t, report.NamespacePolicy.Granted)
	require.Equal(t, "granted", report.NamespacePolicy.Action)
	require.True(t, report.AteapiOK)
	require.True(t, report.WorkspaceOK)
	require.Empty(t, report.RuntimeID)
	require.Empty(t, report.AgentUpdateLines)
}

func TestCheckReportsEveryHardFailure(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, mc := fullDeps("")
	mc.readableErr = errors.New("workspace unreadable")

	report, err := Provision(context.Background(), deps, cfg, true)
	require.Error(t, err)
	msg := err.Error()
	require.Contains(t, msg, "template")
	require.Contains(t, msg, "secret")
	require.Contains(t, msg, "namespace policy")
	require.Contains(t, msg, "workspace")

	// The report is always populated, even on failure.
	require.Len(t, report.Templates, 3)
	for _, ts := range report.Templates {
		require.Equal(t, "missing", ts.Action)
	}
	require.Len(t, report.Secrets, 6)
	for _, s := range report.Secrets {
		require.False(t, s.Present)
		require.Equal(t, "missing", s.Action)
	}
	require.False(t, report.NamespacePolicy.Granted)
	require.False(t, report.WorkspaceOK)
	require.True(t, report.AteapiOK, "NotFound is a server result, not a transport failure")

	require.Empty(t, sub.ensureSnapshot())
	require.Zero(t, creds.writeCount())
	require.Zero(t, policy.ensureCount())
	regN, _ := mc.counts()
	require.Zero(t, regN)
}

func TestCheckPlaceholderIsWarningOnly(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, _ := fullDeps("actor-password")
	populate(cfg, sub, creds, policy, "actor-password")
	ref := substrate.GitCredentialRef("creds", "alpha", "github.com")
	creds.put(ref.Namespace, ref.Secret, ref.Key, substrate.PlaceholderSecretValue)

	report, err := Provision(context.Background(), deps, cfg, true)
	require.NoError(t, err)

	status, found := secretStatus(report, ref.Secret)
	require.True(t, found)
	require.True(t, status.Present)
	require.True(t, status.Placeholder)
	require.Equal(t, "placeholder", status.Action)
	require.Contains(t, strings.Join(report.Warnings, "\n"), "placeholder")
}

func TestProvisionRejectsNonDigestActorImage(t *testing.T) {
	for _, image := range []string{"", "ghcr.io/x/y:latest"} {
		cfg := setupConfig()
		cfg.Substrate.ActorImage = image
		deps, sub, creds, policy, mc := fullDeps("")

		report, err := Provision(context.Background(), deps, cfg, false)
		require.ErrorContains(t, err, "digest", "image %q", image)
		// Template operations are skipped, but the rest of the sweep still runs
		// so the report shows secrets and policy state too.
		require.Empty(t, sub.ensureSnapshot())
		require.Equal(t, 2, creds.writeCount())
		require.Equal(t, 1, policy.ensureCount())
		regN, _ := mc.counts()
		require.Zero(t, regN, "a runtime is never registered after a hard failure")
		require.Empty(t, report.RuntimeID)
		require.Len(t, report.Templates, 3)
		for _, ts := range report.Templates {
			require.Equal(t, "missing", ts.Action)
		}
		require.Len(t, report.Secrets, 6)
		require.Contains(t, strings.Join(report.Warnings, "\n"), "not checked")
	}
}

func TestProvisionValidatesResourceAndFidelityInputs(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*config.Config)
		field  string
	}{
		{"memory", func(c *config.Config) { c.Substrate.ActorMemoryMB = 0 }, "actor_memory_mb"},
		{"cpu zero", func(c *config.Config) { c.Substrate.ActorCPUMillis = 0 }, "actor_cpu_millis"},
		{"cpu over max", func(c *config.Config) { c.Substrate.ActorCPUMillis = 1000000 }, "actor_cpu_millis"},
		{"fidelity", func(c *config.Config) { c.Substrate.SnapshotFidelity = "DISK" }, "snapshot_fidelity"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := setupConfig()
			tc.mutate(&cfg)
			deps, _, creds, policy, mc := fullDeps("")

			report, err := Provision(context.Background(), deps, cfg, false)
			require.ErrorContains(t, err, tc.field)
			// The sweep continues even though a client input is invalid.
			require.Equal(t, 2, creds.writeCount())
			require.Equal(t, 1, policy.ensureCount())
			require.Len(t, report.Secrets, 6)
			require.Equal(t, "granted-by-setup", report.NamespacePolicy.Action)
			regN, _ := mc.counts()
			require.Zero(t, regN)
			require.Empty(t, report.RuntimeID)
		})
	}
}

func TestProvisionDryRunReportsTemplateDrift(t *testing.T) {
	cfg := setupConfig()
	deps, sub, _, _, _ := fullDeps("")

	drifted := expectedSpec(cfg, "tmpl-a", "")
	drifted.MemoryMB = 1024
	sub.templates[expectedSpec(cfg, "tmpl-a", "").Name] = drifted

	report, err := Provision(context.Background(), deps, cfg, true)
	require.ErrorContains(t, err, "drifted")

	actions := map[string]string{}
	for _, ts := range report.Templates {
		actions[ts.Profile] = ts.Action
	}
	require.Equal(t, "drift", actions["alpha"])
	require.Equal(t, "drift", actions["beta"])
	require.Equal(t, "missing", actions["gamma"])
}

func TestCheckTransportErrorLeavesAteapiNotOK(t *testing.T) {
	cfg := setupConfig()
	deps, sub, _, _, _ := fullDeps("")
	sub.checkErr = errors.New("connection refused")

	report, err := Provision(context.Background(), deps, cfg, true)
	require.ErrorContains(t, err, "connection refused")
	require.False(t, report.AteapiOK, "a transport failure is not an ateapi result")
}

func TestProvisionNilGetenvUsesProcessEnv(t *testing.T) {
	t.Setenv("OPENCODE_SERVER_PASSWORD", "env-password")
	cfg := setupConfig()
	deps, sub, _, _, _ := fullDeps("")
	deps.Getenv = nil

	_, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)
	require.Equal(t, "env-password", sub.templates[expectedSpec(cfg, "tmpl-a", "env-password").Name].Env["OPENCODE_SERVER_PASSWORD"])
}

func TestProvisionReportsAlreadyGrantedNamespacePolicy(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, mc := fullDeps("actor-password")
	populate(cfg, sub, creds, policy, "actor-password")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)

	require.True(t, report.NamespacePolicy.Granted)
	require.Equal(t, "granted", report.NamespacePolicy.Action)
	require.Zero(t, policy.ensureCount(), "an existing grant is not rewritten")
	require.NotContains(t, strings.Join(report.Warnings, "\n"), "restart")
	require.Equal(t, "rt-1", report.RuntimeID)
	regN, _ := mc.counts()
	require.Equal(t, 1, regN)
}

func TestProvisionSkipsRegistrationAfterWriteFailure(t *testing.T) {
	cfg := setupConfig()
	deps, sub, _, _, mc := fullDeps("")
	sub.ensureErr = errors.New("template write failed")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.ErrorContains(t, err, "template write failed")
	require.Empty(t, report.RuntimeID)
	require.Empty(t, report.AgentUpdateLines)
	regN, _ := mc.counts()
	require.Zero(t, regN, "a failed sweep never registers")
	require.Contains(t, strings.Join(report.Warnings, "\n"), "registration skipped")
}

func TestProvisionDryRunMissingSecretKeyKeepsSentinel(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, _ := fullDeps("")
	populate(cfg, sub, creds, policy, "")
	ref := substrate.ModelCredentialRef("creds", "alpha")
	creds.put(ref.Namespace, ref.Secret, "other-key", "real-value")
	creds.mu.Lock()
	delete(creds.data, creds.key(ref.Namespace, ref.Secret, ref.Key))
	creds.mu.Unlock()

	report, err := Provision(context.Background(), deps, cfg, true)
	require.ErrorIs(t, err, substrate.ErrNotFound)
	require.Zero(t, creds.writeCount())

	status, found := secretStatus(report, ref.Secret)
	require.True(t, found)
	require.False(t, status.Present)
	require.Equal(t, "missing", status.Action)
}
func TestProvisionAddsMissingSecretKeyWithoutOverwriting(t *testing.T) {
	cfg := setupConfig()
	deps, sub, creds, policy, _ := fullDeps("actor-password")
	populate(cfg, sub, creds, policy, "")
	ref := substrate.ModelCredentialRef("creds", "alpha")
	creds.put(ref.Namespace, ref.Secret, "other-key", "real-value")
	creds.mu.Lock()
	delete(creds.data, creds.key(ref.Namespace, ref.Secret, ref.Key))
	creds.mu.Unlock()

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)

	status, found := secretStatus(report, ref.Secret)
	require.True(t, found)
	require.True(t, status.Present)
	require.True(t, status.Placeholder)
	require.Equal(t, "created", status.Action)
	v, ok := creds.value(ref.Namespace, ref.Secret, ref.Key)
	require.True(t, ok)
	require.Equal(t, substrate.PlaceholderSecretValue, v)
	other, ok := creds.value(ref.Namespace, ref.Secret, "other-key")
	require.True(t, ok)
	require.Equal(t, "real-value", other, "other keys are preserved")
}

func TestCheckUnknownModelProviderIsHardError(t *testing.T) {
	cfg := setupConfig()
	p := cfg.Profiles["gamma"]
	p.ModelProvider = "unknownvendor"
	cfg.Profiles["gamma"] = p
	deps, _, _, _, _ := fullDeps("")

	report, err := Provision(context.Background(), deps, cfg, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "has no known host")
	// The hard error already says the provider is unknown; the warning would
	// duplicate it, so none is emitted.
	require.NotContains(t, strings.Join(report.Warnings, "\n"), "unrecognized model provider")
}

func TestProvisionEmptyActorTemplateSkipsReportRow(t *testing.T) {
	cfg := setupConfig()
	cfg.Profiles["delta"] = config.Profile{Model: "m"} // no actor_template
	deps, _, _, _, _ := fullDeps("")

	report, err := Provision(context.Background(), deps, cfg, true)
	require.ErrorContains(t, err, "actor_template")
	require.Len(t, report.Templates, 3, "only the valid profiles are reported")
	for _, ts := range report.Templates {
		require.NotEmpty(t, ts.Name)
		require.NotEqual(t, "delta", ts.Profile)
	}
}

// A transient (not drift/not-found) check failure must still surface as a warning even when Ensure later succeeds.
func TestProvisionTransientCheckErrorSurfacesWarning(t *testing.T) {
	cfg := setupConfig()
	deps, sub, _, _, _ := fullDeps("actor-password")
	sub.checkErr = errors.New("connection refused")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err, "EnsureTemplate succeeds despite the failed check")
	require.Len(t, report.Templates, 3)
	for _, ts := range report.Templates {
		require.Equal(t, "verified", ts.Action)
	}
	require.Contains(t, strings.Join(report.Warnings, "\n"), "check failed")
}

func TestProvisionRequiresCollaborators(t *testing.T) {
	cfg := setupConfig()
	_, err := Provision(context.Background(), Deps{}, cfg, true)
	require.ErrorContains(t, err, "substrate client is required")

	deps, _, _, _, _ := fullDeps("")
	deps.Credentials = nil
	_, err = Provision(context.Background(), deps, cfg, true)
	require.ErrorContains(t, err, "credentials are required")

	deps, _, _, _, _ = fullDeps("")
	deps.Policy = nil
	_, err = Provision(context.Background(), deps, cfg, true)
	require.ErrorContains(t, err, "namespace policy is required")

	deps, _, _, _, _ = fullDeps("")
	deps.Multica = nil
	_, err = Provision(context.Background(), deps, cfg, true)
	require.ErrorContains(t, err, "multica client is required")
}

func TestProvisionRegistrationPlaceholderWithoutBindings(t *testing.T) {
	cfg := setupConfig()
	cfg.Bindings = nil
	deps, _, _, _, _ := fullDeps("actor-password")

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)
	require.Equal(t, []string{
		"multica agent update <agent-id> --runtime-id rt-1",
	}, report.AgentUpdateLines)
}

// An empty OPENCODE_SERVER_PASSWORD must fail: the actor agent server would
// run without authentication. The sweep still runs and the report is
// populated, but the runtime is never registered.
func TestProvisionRequiresServerPassword(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		cfg := setupConfig()
		deps, sub, creds, _, mc := fullDeps("")

		report, err := Provision(context.Background(), deps, cfg, dryRun)
		require.ErrorContains(t, err, "OPENCODE_SERVER_PASSWORD must be set", "dryRun=%v", dryRun)
		require.ErrorContains(t, err, "without authentication", "dryRun=%v", dryRun)

		if dryRun {
			require.Empty(t, sub.ensureSnapshot(), "dry run never ensures templates")
		} else {
			require.NotEmpty(t, sub.ensureSnapshot())
		}
		wantWrites := 2
		if dryRun {
			wantWrites = 0
		}
		require.Equal(t, wantWrites, creds.writeCount(), "dryRun=%v", dryRun)
		regN, _ := mc.counts()
		require.Zero(t, regN, "a runtime is never registered without the password")
		require.Empty(t, report.RuntimeID, "dryRun=%v", dryRun)
	}
}

// A real credential written concurrently after provisionSecret's read must
// survive: the placeholder write must not clobber it.
func TestProvisionPlaceholderDoesNotClobberConcurrentCredential(t *testing.T) {
	cfg := setupConfig()
	deps, _, creds, _, _ := fullDeps("actor-password")
	ref := substrate.ModelCredentialRef("creds", "alpha")
	creds.raceWrite = func(ns, name, key string) {
		creds.mu.Lock()
		defer creds.mu.Unlock()
		creds.secrets[creds.secretKey(ns, name)] = true
		creds.data[creds.key(ns, name, key)] = "real-pat"
	}

	report, err := Provision(context.Background(), deps, cfg, false)
	require.NoError(t, err)

	v, ok := creds.value(ref.Namespace, ref.Secret, ref.Key)
	require.True(t, ok)
	require.Equal(t, "real-pat", v, "the placeholder must not overwrite the concurrent real value")

	status, found := secretStatus(report, ref.Secret)
	require.True(t, found)
	require.True(t, status.Present)
	require.False(t, status.Placeholder)
	require.Equal(t, "verified", status.Action)
	require.NotContains(t, strings.Join(report.Warnings, "\n"), "placeholder secret "+ref.Secret)
}
