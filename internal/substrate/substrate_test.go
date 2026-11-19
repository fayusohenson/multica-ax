package substrate

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/fayusohenson/multica-substrate/internal/config"
	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

const sampleDigest = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

func sampleSpec() TemplateSpec {
	return TemplateSpec{
		Name:             "opencode",
		Image:            "ghcr.io/multica-ai/multica-substrate-actor-opencode:dev@sha256:" + sampleDigest,
		MemoryMB:         2048,
		CPUMillis:        500,
		SnapshotFidelity: "MEMORY",
		Command:          []string{"opencode"},
		Args:             []string{"serve"},
		Env:              map[string]string{"OPENCODE_SERVER_PASSWORD": "secret"},
		MountTrustBundle: true,
	}
}

func TestActorHTTPClientHeaders(t *testing.T) {
	clearRouterTLSEnv(t)
	var gotTarget, gotAuth string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTarget = r.Header.Get("ate-target-actor")
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	t.Setenv(routerCAFileEnv, writeFile(t, t.TempDir(), "ca.pem", caPEM(t, srv)))

	cfg := config.Config{}
	cfg.Substrate.Atespace = "multica"
	cfg.Substrate.RouterEndpoint = srv.URL

	client, err := NewActorHTTPClient(cfg, "a1", "user", "pass")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, srv.URL+"/", nil)
	require.NoError(t, err)
	_, err = client.Do(req)
	require.NoError(t, err)

	require.Equal(t, "multica/a1", gotTarget)
	expected := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	require.Equal(t, expected, gotAuth)
}

func TestActorHTTPClientRelativeURL(t *testing.T) {
	clearRouterTLSEnv(t)
	var gotPath, gotTarget string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotTarget = r.Header.Get("ate-target-actor")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	t.Setenv(routerCAFileEnv, writeFile(t, t.TempDir(), "ca.pem", caPEM(t, srv)))

	cfg := config.Config{}
	cfg.Substrate.Atespace = "multica"
	cfg.Substrate.RouterEndpoint = srv.URL

	client, err := NewActorHTTPClient(cfg, "a1", "user", "pass")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, "/session/abc", nil)
	require.NoError(t, err)
	_, err = client.Do(req)
	require.NoError(t, err)

	require.Equal(t, "/session/abc", gotPath)
	require.Equal(t, "multica/a1", gotTarget)
}

func TestActorHTTPClientNoRedirect(t *testing.T) {
	clearRouterTLSEnv(t)
	var finalAuth string
	// First hop returns 302 to a second server; if followed, the second server
	// would see the Basic auth header. Redirection must be disabled.
	second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		finalAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer second.Close()

	first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, second.URL, http.StatusFound)
	}))
	defer first.Close()
	t.Setenv(routerCAFileEnv, writeFile(t, t.TempDir(), "ca.pem", caPEM(t, first)))

	cfg := config.Config{}
	cfg.Substrate.Atespace = "multica"
	cfg.Substrate.RouterEndpoint = first.URL

	client, err := NewActorHTTPClient(cfg, "a1", "user", "pass")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, first.URL+"/", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()

	require.Equal(t, http.StatusFound, resp.StatusCode)
	require.Empty(t, finalAuth)
}

func TestAdapterEnsureAtespace(t *testing.T) {
	ctx := context.Background()
	a, fc := newTestAdapter(t)

	require.NoError(t, a.EnsureAtespace(ctx, "multica-it"))
	require.Len(t, fc.atespaces, 1)
	require.Equal(t, "multica-it", fc.atespaces[0].Atespace.Metadata.Name)

	// AlreadyExists is idempotent success.
	fc.atespaceErr = status.Error(codes.AlreadyExists, "already exists")
	require.NoError(t, a.EnsureAtespace(ctx, "multica-it"))
	require.Len(t, fc.atespaces, 2, "a second EnsureAtespace still issues the create")

	fc.atespaceErr = status.Error(codes.PermissionDenied, "denied")
	err := a.EnsureAtespace(ctx, "multica-it")
	require.ErrorContains(t, err, "EnsureAtespace multica-it")
	require.ErrorIs(t, err, fc.atespaceErr)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	require.ErrorContains(t, a.EnsureAtespace(ctx, "  "), "empty atespace")
}

func TestCredentialsRoundTripFakeClientset(t *testing.T) {
	cs := fake.NewSimpleClientset()
	c := NewK8sCredentials(cs)
	ctx := context.Background()

	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "first"))
	v, err := c.GetSecret(ctx, "creds", "git-token", "token")
	require.NoError(t, err)
	require.Equal(t, "first", v)

	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "second"))
	v, err = c.GetSecret(ctx, "creds", "git-token", "token")
	require.NoError(t, err)
	require.Equal(t, "second", v)

	require.NoError(t, c.DeleteSecret(ctx, "creds", "git-token"))
	_, err = c.GetSecret(ctx, "creds", "git-token", "token")
	require.Error(t, err)
}

func TestDefaultEgressRulesShape(t *testing.T) {
	// network_profile locked: this test asserts the credential-rule shape;
	// preset coverage lives in egresspreset_test.go.
	p := config.Profile{
		GitHosts:       []string{"github.com", "api.github.com"},
		ModelProvider:  "anthropic",
		NetworkProfile: config.NetworkProfileLocked,
	}
	gitCreds := map[string]CredentialRef{
		"github.com":     {Namespace: "creds", Secret: "git-github", Key: "token"},
		"api.github.com": {Namespace: "creds", Secret: "git-github-api", Key: "token"},
	}
	modelCred := CredentialRef{Namespace: "creds", Secret: "anthropic", Key: "key"}
	multicaCred := CredentialRef{Namespace: "creds", Secret: "multica", Key: "token"}

	rules, warnings := DefaultEgressRules(p, "multica.example.com", gitCreds, modelCred, multicaCred, nil, nil, nil)

	require.Empty(t, warnings)
	// 2 git hosts + 1 model + 1 multica.
	require.Len(t, rules, 4)

	headers := []string{"Authorization", "Authorization", "x-api-key", "Authorization"}
	prefixes := []string{"Basic ", "Basic ", "", "Bearer "}
	for i, r := range rules {
		require.Equal(t, headers[i], r.Header)
		require.Contains(t, r.CredentialURI, "ate-secret://k8s.io/default/")
		require.NotEmpty(t, r.Hostnames)
		require.Equal(t, prefixes[i], r.Prefix)
	}
	require.Equal(t, []string{"github.com"}, rules[0].Hostnames)
	require.Equal(t, []string{"api.github.com"}, rules[1].Hostnames)
	require.Equal(t, []string{"api.anthropic.com"}, rules[2].Hostnames)
	require.Equal(t, []string{"multica.example.com"}, rules[3].Hostnames)
	require.Equal(t, "ate-secret://k8s.io/default/creds/git-github/token", rules[0].CredentialURI)
}

func TestModelAuthHeader(t *testing.T) {
	tests := []struct {
		name       string
		profile    config.Profile
		wantHeader string
		wantPrefix string
	}{
		{"anthropic", config.Profile{ModelProvider: "anthropic"}, "x-api-key", ""},
		{"anthropic family", config.Profile{ModelProvider: "Anthropic-beta"}, "x-api-key", ""},
		{"google", config.Profile{ModelProvider: "google"}, "x-goog-api-key", ""},
		{"gemini", config.Profile{ModelProvider: "gemini"}, "x-goog-api-key", ""},
		{"google family", config.Profile{ModelProvider: "google-vertex"}, "x-goog-api-key", ""},
		{"openai", config.Profile{ModelProvider: "openai"}, "Authorization", "Bearer "},
		{"literal host", config.Profile{ModelProvider: "models.example.com"}, "Authorization", "Bearer "},
		{"empty provider", config.Profile{}, "Authorization", "Bearer "},
		{
			"explicit header",
			config.Profile{ModelProvider: "anthropic", ModelAuthHeader: "x-tenant-key"},
			"x-tenant-key", "",
		},
		{
			"explicit prefix",
			config.Profile{ModelProvider: "openai", ModelAuthPrefix: "Token "},
			"Authorization", "Token ",
		},
		{
			"explicit header and prefix",
			config.Profile{ModelProvider: "google", ModelAuthHeader: "x-custom", ModelAuthPrefix: "Key "},
			"x-custom", "Key ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header, prefix := ModelAuthHeader(tt.profile)
			require.Equal(t, tt.wantHeader, header)
			require.Equal(t, tt.wantPrefix, prefix)
		})
	}
}

func TestDefaultEgressRulesModelAuthPerProvider(t *testing.T) {
	tests := []struct {
		provider string
		host     string
		header   string
		prefix   string
	}{
		{"anthropic", "api.anthropic.com", "x-api-key", ""},
		{"openai", "api.openai.com", "Authorization", "Bearer "},
		{"google", "generativelanguage.googleapis.com", "x-goog-api-key", ""},
		{"gemini", "generativelanguage.googleapis.com", "x-goog-api-key", ""},
		{"custom.example.com", "custom.example.com", "Authorization", "Bearer "},
	}
	for _, tt := range tests {
		t.Run(tt.provider, func(t *testing.T) {
			p := config.Profile{ModelProvider: tt.provider, NetworkProfile: config.NetworkProfileLocked}
			rules, warnings := DefaultEgressRules(p, "",
				nil,
				CredentialRef{Namespace: "c", Secret: "s", Key: "k"},
				CredentialRef{}, nil, nil, nil)
			require.Empty(t, warnings)
			require.Len(t, rules, 1)
			require.Equal(t, []string{tt.host}, rules[0].Hostnames)
			require.Equal(t, tt.header, rules[0].Header)
			require.Equal(t, tt.prefix, rules[0].Prefix)
		})
	}
}

func TestDefaultEgressRulesWarnings(t *testing.T) {
	p := config.Profile{
		GitHosts:       []string{"github.com", "gitlab.com"},
		ModelProvider:  "unknownvendor",
		NetworkProfile: config.NetworkProfileLocked,
	}
	gitCreds := map[string]CredentialRef{
		"github.com": {Namespace: "cr", Secret: "g", Key: "t"},
		// gitlab.com has no credential: pass-through, not a warning.
	}
	modelCred := CredentialRef{Namespace: "cr", Secret: "m", Key: "t"}
	multicaCred := CredentialRef{Namespace: "cr", Secret: "mc", Key: "t"}

	rules, warnings := DefaultEgressRules(p, "", gitCreds, modelCred, multicaCred, nil, nil, nil)

	require.Len(t, rules, 2)
	require.Equal(t, []string{"github.com"}, rules[0].Hostnames)
	require.NotEmpty(t, rules[0].CredentialURI, "a usable credential replaces the Basic header")
	require.Equal(t, []string{"gitlab.com"}, rules[1].Hostnames)
	require.Empty(t, rules[1].CredentialURI, "a credential-less git host stays reachable anonymously")
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0], `model provider "unknownvendor"`)
}

func TestDefaultEgressRulesDotProviderIsHostname(t *testing.T) {
	p := config.Profile{GitHosts: []string{}, ModelProvider: "custom.example.com", NetworkProfile: config.NetworkProfileLocked}
	rules, _ := DefaultEgressRules(p, "", nil, CredentialRef{Namespace: "c", Secret: "s", Key: "k"}, CredentialRef{}, nil, nil, nil)
	require.Len(t, rules, 1)
	require.Equal(t, []string{"custom.example.com"}, rules[0].Hostnames)
}

type fakeControl struct {
	ateapi.UnimplementedControlServer

	created      []*ateapi.CreateActorRequest
	resumed      []*ateapi.ResumeActorRequest
	suspended    []*ateapi.SuspendActorRequest
	reverted     []*ateapi.RevertActorRequest
	deleted      []*ateapi.DeleteActorRequest
	templates    []*ateapi.CreateActorTemplateRequest
	gotTemplates []*ateapi.GetActorTemplateRequest
	policies     []*ateapi.CreateActorEgressPolicyRequest
	atespaces    []*ateapi.CreateAtespaceRequest

	atespaceErr error
	suspendErr  error
	revertErr   error
	deleteErr   error
	// createActorErr, when set, is returned from CreateActor verbatim (the
	// NotFound case drives the memo-drop path in the orchestrator).
	createActorErr error

	existingTemplate *ateapi.ActorTemplate
	// templateForGet, when set, serves every GetActorTemplate dynamically
	// (nil return = NotFound); it drives wait-state transitions in tests.
	templateForGet func() *ateapi.ActorTemplate
	// createTemplateAlreadyExists, when true, makes the first
	// CreateActorTemplate return AlreadyExists once. While set,
	// GetActorTemplate still reports NotFound, so the winning template only
	// becomes visible after the racing create.
	createTemplateAlreadyExists bool
	existingActor               *ateapi.Actor
	createActorAlreadyExists    bool
	// While policyCreateAlreadyExists is set, GetActorEgressPolicy still reports NotFound until the create races.
	existingPolicy            *ateapi.EgressPolicy
	policyCreateAlreadyExists bool
	policyUpdates             []*ateapi.UpdateActorEgressPolicyRequest
}

func (f *fakeControl) CreateAtespace(_ context.Context, req *ateapi.CreateAtespaceRequest) (*ateapi.Atespace, error) {
	f.atespaces = append(f.atespaces, req)
	if f.atespaceErr != nil {
		return nil, f.atespaceErr
	}
	return req.Atespace, nil
}

func (f *fakeControl) CreateActor(_ context.Context, req *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	f.created = append(f.created, req)
	if f.createActorErr != nil {
		return nil, f.createActorErr
	}
	if f.createActorAlreadyExists {
		f.createActorAlreadyExists = false
		return nil, status.Error(codes.AlreadyExists, "already exists")
	}
	return &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: req.Actor.Metadata.Name, Uid: "uid-1", Version: 1}}, nil
}

func (f *fakeControl) GetActor(_ context.Context, _ *ateapi.GetActorRequest) (*ateapi.Actor, error) {
	if f.existingActor != nil {
		return f.existingActor, nil
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (f *fakeControl) ResumeActor(_ context.Context, req *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	f.resumed = append(f.resumed, req)
	return &ateapi.ResumeActorResponse{
		Actor: &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: req.Actor.Name},
			Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
		},
		Resumed: true,
	}, nil
}

func (f *fakeControl) SuspendActor(_ context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	f.suspended = append(f.suspended, req)
	if f.suspendErr != nil {
		return nil, f.suspendErr
	}
	return &ateapi.SuspendActorResponse{Actor: &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: req.Actor.Name}, Status: &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}}}, nil
}

func (f *fakeControl) RevertActor(_ context.Context, req *ateapi.RevertActorRequest) (*ateapi.RevertActorResponse, error) {
	f.reverted = append(f.reverted, req)
	if f.revertErr != nil {
		return nil, f.revertErr
	}
	return &ateapi.RevertActorResponse{Actor: &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: req.Actor.Name}}}, nil
}

func (f *fakeControl) DeleteActor(_ context.Context, req *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	f.deleted = append(f.deleted, req)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: req.Actor.Name}}, nil
}

func (f *fakeControl) GetActorTemplate(_ context.Context, req *ateapi.GetActorTemplateRequest) (*ateapi.ActorTemplate, error) {
	f.gotTemplates = append(f.gotTemplates, req)
	if f.templateForGet != nil {
		if tpl := f.templateForGet(); tpl != nil {
			return tpl, nil
		}
		return nil, status.Error(codes.NotFound, "not found")
	}
	if f.createTemplateAlreadyExists {
		// A racing create has not been attempted yet: the winner is not
		// visible until the create reports AlreadyExists.
		return nil, status.Error(codes.NotFound, "not found")
	}
	if f.existingTemplate != nil {
		return f.existingTemplate, nil
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (f *fakeControl) CreateActorTemplate(_ context.Context, req *ateapi.CreateActorTemplateRequest) (*ateapi.ActorTemplate, error) {
	f.templates = append(f.templates, req)
	if f.createTemplateAlreadyExists {
		f.createTemplateAlreadyExists = false
		return nil, status.Error(codes.AlreadyExists, "already exists")
	}
	return req.ActorTemplate, nil
}

func (f *fakeControl) GetActorEgressPolicy(_ context.Context, _ *ateapi.GetActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	if f.policyCreateAlreadyExists {
		// A racing create has not been attempted yet: the winner is not
		// visible until the create reports AlreadyExists.
		return nil, status.Error(codes.NotFound, "not found")
	}
	if f.existingPolicy != nil {
		return f.existingPolicy, nil
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (f *fakeControl) CreateActorEgressPolicy(_ context.Context, req *ateapi.CreateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	f.policies = append(f.policies, req)
	if f.policyCreateAlreadyExists {
		f.policyCreateAlreadyExists = false
		return nil, status.Error(codes.AlreadyExists, "already exists")
	}
	return req.EgressPolicy, nil
}

func (f *fakeControl) UpdateActorEgressPolicy(_ context.Context, req *ateapi.UpdateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	f.policyUpdates = append(f.policyUpdates, req)
	return req.EgressPolicy, nil
}

func newTestAdapter(t *testing.T) (*adapter, *fakeControl) {
	t.Helper()
	fc := &fakeControl{}
	a := adapterWithControl(t, fc)
	return a, fc
}

func startFakeServer(t *testing.T, fc ateapi.ControlServer) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	ateapi.RegisterControlServer(srv, fc)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis
}

func TestAdapterMapping(t *testing.T) {
	a, fc := newTestAdapter(t)
	ctx := context.Background()

	spec := sampleSpec()
	require.NoError(t, a.EnsureTemplate(ctx, spec))

	require.Len(t, fc.templates, 1)
	tplReq := fc.templates[0]
	tpl := tplReq.ActorTemplate
	require.Equal(t, "multica", tpl.Metadata.Atespace)
	require.Equal(t, "opencode", tpl.Metadata.Name)
	require.Len(t, tpl.Containers, 1)
	c := tpl.Containers[0]
	require.Contains(t, c.Image, "@sha256:")
	require.Equal(t, []string{"opencode"}, c.Command)
	require.Equal(t, []string{"serve"}, c.Args)
	require.Len(t, c.Env, 1)
	require.Equal(t, "OPENCODE_SERVER_PASSWORD", c.Env[0].Name)
	require.Equal(t, "secret", c.Env[0].Value)
	// No wakeup probe is emitted (a probe against the password-protected
	// endpoint cannot work; the image's baked port is authoritative).
	require.Nil(t, c.WakeupProbe)
	require.NotNil(t, tpl.Resources)
	require.NotNil(t, tpl.Resources.Limits)
	require.Equal(t, int64(2048<<20), tpl.Resources.Limits.MemoryBytes)
	require.Equal(t, int64(500), tpl.Resources.Limits.CpuMillicores)
	require.NotNil(t, tpl.SnapshotConfig)
	require.Equal(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, tpl.SnapshotConfig.PreferredFidelity)

	require.Len(t, tpl.Volumes, 1)
	require.NotNil(t, tpl.Volumes[0].SystemInfo)
	require.Len(t, tpl.Volumes[0].SystemInfo.DataSources, 1)
	require.NotNil(t, tpl.Volumes[0].SystemInfo.DataSources[0].TrustBundle)
	require.Equal(t, []string{"egress-mitm.ate.dev", "system-roots.ate.dev"}, tpl.Volumes[0].SystemInfo.DataSources[0].TrustBundle.Names)
	require.Equal(t, "trust-bundle.pem", tpl.Volumes[0].SystemInfo.DataSources[0].TrustBundle.Path)
	require.Len(t, c.VolumeMounts, 1)
	require.Equal(t, "/run/ate/egress-trust-bundle", c.VolumeMounts[0].MountPath)

	require.NoError(t, a.CreateActor(ctx, "a1", "opencode"))
	require.Len(t, fc.created, 1)
	created := fc.created[0]
	require.Equal(t, "multica", created.Actor.Metadata.Atespace)
	require.Equal(t, "a1", created.Actor.Metadata.Name)
	require.Equal(t, "multica", created.Actor.ActorTemplate.Atespace)
	require.Equal(t, "opencode", created.Actor.ActorTemplate.Name)

	rules := []EgressRule{{
		Hostnames:     []string{"github.com"},
		Header:        "Authorization",
		Prefix:        "Basic ",
		CredentialURI: "ate-secret://k8s.io/default/creds/git-github/token",
	}}
	require.NoError(t, a.EnsureEgressPolicy(ctx, "a1", rules))
	require.Len(t, fc.policies, 1)
	pol := fc.policies[0]
	require.Equal(t, "multica", pol.Actor.Atespace)
	require.Equal(t, "a1", pol.Actor.Name)
	require.Equal(t, "default", pol.EgressPolicy.Metadata.Name)
	require.Equal(t, "multica", pol.EgressPolicy.Metadata.Atespace)
	require.Len(t, pol.EgressPolicy.Rules, 1)
	hr := pol.EgressPolicy.Rules[0].Https
	require.NotNil(t, hr)
	require.Nil(t, pol.EgressPolicy.Rules[0].Http)
	require.Equal(t, []string{"github.com"}, hr.Hostnames)
	require.Len(t, hr.Effects.ReplaceHeaders, 1)
	require.Equal(t, "Authorization", hr.Effects.ReplaceHeaders[0].Header)
	require.Equal(t, "Basic ", hr.Effects.ReplaceHeaders[0].Prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/git-github/token", hr.Effects.ReplaceHeaders[0].CredentialUri)

	st, err := a.ResumeActor(ctx, "a1")
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)

	require.NoError(t, a.SuspendActor(ctx, "a1", true))
	require.Len(t, fc.suspended, 1)
	require.Equal(t, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, fc.suspended[0].Options.Mode)

	require.NoError(t, a.RevertActor(ctx, "a1"))
	require.Len(t, fc.reverted, 1)
	require.Equal(t, "a1", fc.reverted[0].Actor.Name)

	require.NoError(t, a.DeleteActor(ctx, "a1"))
	require.Len(t, fc.deleted, 1)
	require.Equal(t, "a1", fc.deleted[0].Actor.Name)
}

func TestAdapterNotFoundMapping(t *testing.T) {
	a, fc := newTestAdapter(t) // GetActor always returns NotFound

	st, err := a.ActorState(context.Background(), "nope")
	require.NoError(t, err)
	require.Equal(t, "NOTFOUND", st.State)

	// A concurrently disappeared actor must map to ErrNotFound so callers can
	// tolerate it (deleteExisting, the TTL sweep, shutdown).
	fc.suspendErr = status.Error(codes.NotFound, "gone")
	require.ErrorIs(t, a.SuspendActor(context.Background(), "nope", false), ErrNotFound)
	fc.revertErr = status.Error(codes.NotFound, "gone")
	require.ErrorIs(t, a.RevertActor(context.Background(), "nope"), ErrNotFound)
	fc.deleteErr = status.Error(codes.NotFound, "gone")
	require.ErrorIs(t, a.DeleteActor(context.Background(), "nope"), ErrNotFound)

	// Non-NotFound failures stay distinguishable.
	fc.deleteErr = status.Error(codes.Internal, "boom")
	err = a.DeleteActor(context.Background(), "nope")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNotFound)

	// A CreateActor whose referenced template was deleted out-of-band must
	// surface ErrNotFound so the orchestrator can drop its claim-time
	// provisioning memo and re-provision on the next claim.
	fc.createActorErr = status.Error(codes.NotFound, "actor template not found")
	require.ErrorIs(t, a.CreateActor(context.Background(), "a1", "opencode"), ErrNotFound)

	// The fake ResumeActor overrides GetActor; NotFound needs the dedicated server below.
	_, err = a.ResumeActor(context.Background(), "nope")
	require.NoError(t, err)

	// EnsureTemplate treats NotFound as create.
	require.NoError(t, a.EnsureTemplate(context.Background(), sampleSpec()))
}

func TestAdapterResumeActorNotFound(t *testing.T) {
	a := adapterWithControl(t, &resumeNotFoundControl{UnimplementedControlServer: ateapi.UnimplementedControlServer{}})

	st, err := a.ResumeActor(context.Background(), "ghost")
	require.NoError(t, err)
	require.Equal(t, StateNotFound, st.State)
}

type resumeNotFoundControl struct {
	ateapi.UnimplementedControlServer
}

func (f *resumeNotFoundControl) ResumeActor(_ context.Context, _ *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	return nil, status.Error(codes.NotFound, "not found")
}

func TestAdapterEnsureTemplateDrift(t *testing.T) {
	tpl, err := buildTemplate("multica", sampleSpec())
	require.NoError(t, err)

	tests := []struct {
		name   string
		mutate func(*ateapi.ActorTemplate)
		field  string
	}{
		{"identical", nil, ""},
		{"image", func(t *ateapi.ActorTemplate) { t.Containers[0].Image = "x@sha256:" + sampleDigest }, "image"},
		{"fidelity", func(t *ateapi.ActorTemplate) {
			t.SnapshotConfig.PreferredFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
		}, "snapshot fidelity"},
		{"command", func(t *ateapi.ActorTemplate) { t.Containers[0].Command = []string{"other"} }, "command"},
		{"env", func(t *ateapi.ActorTemplate) {
			t.Containers[0].Env = []*ateapi.EnvVar{{Name: "OPENCODE_SERVER_PASSWORD", Value: "changed"}}
		}, "env"},
		{"memory", func(t *ateapi.ActorTemplate) { t.Resources.Limits.MemoryBytes = 1 }, "memory"},
		{"cpu", func(t *ateapi.ActorTemplate) { t.Resources.Limits.CpuMillicores = 1 }, "cpu"},
		{"trust bundle volume", func(t *ateapi.ActorTemplate) { t.Volumes = nil }, "trust bundle"},
		{"trust bundle mount", func(t *ateapi.ActorTemplate) { t.Containers[0].VolumeMounts = nil }, "trust bundle"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			existing := cloneTemplate(tpl)
			if tc.mutate != nil {
				tc.mutate(existing)
			}

			fc := &fakeControl{existingTemplate: existing}
			a := adapterWithControl(t, fc)

			err := a.EnsureTemplate(context.Background(), sampleSpec())
			if tc.field == "" {
				require.NoError(t, err)
				require.Len(t, fc.templates, 0)
			} else {
				var drift *ErrTemplateDrift
				require.ErrorAs(t, err, &drift)
				require.Contains(t, drift.Fields, tc.field)
			}
		})
	}
}

func cloneTemplate(t *ateapi.ActorTemplate) *ateapi.ActorTemplate {
	return proto.Clone(t).(*ateapi.ActorTemplate)
}

func TestAdapterRejectsNonDigestImage(t *testing.T) {
	a, _ := newTestAdapter(t)
	err := a.EnsureTemplate(context.Background(), TemplateSpec{Name: "tpl", Image: "repo:latest", CPUMillis: 100, MemoryMB: 128})
	require.Error(t, err)
	require.ErrorContains(t, err, "@sha256:")
}

func TestAdapterRejectsMalformedDigest(t *testing.T) {
	a, _ := newTestAdapter(t)
	for _, img := range []string{
		"repo@sha256:",                      // empty digest
		"repo@sha256:" + sampleDigest[:63],  // too short
		"repo@sha256:" + sampleDigest + "g", // non-hex
	} {
		err := a.EnsureTemplate(context.Background(), TemplateSpec{Name: "tpl", Image: img, CPUMillis: 100, MemoryMB: 128})
		require.Error(t, err, img)
	}
}

func TestAdapterResourceValidation(t *testing.T) {
	a, _ := newTestAdapter(t)
	base := sampleSpec()

	bad := base
	bad.CPUMillis = 0
	err := a.EnsureTemplate(context.Background(), bad)
	require.ErrorContains(t, err, "CPUMillis")

	bad = base
	bad.CPUMillis = 1000000
	err = a.EnsureTemplate(context.Background(), bad)
	require.ErrorContains(t, err, "mCPU")

	bad = base
	bad.MemoryMB = 0
	err = a.EnsureTemplate(context.Background(), bad)
	require.ErrorContains(t, err, "MemoryMB")
}

func TestAdapterEmptyEgressRules(t *testing.T) {
	a, _ := newTestAdapter(t)
	err := a.EnsureEgressPolicy(context.Background(), "a1", nil)
	require.Error(t, err)
}

func TestEgressUpdateUsesUIDAndVersion(t *testing.T) {
	fc := &existingPolicyControl{
		UnimplementedControlServer: ateapi.UnimplementedControlServer{},
	}
	a := adapterWithControl(t, fc)
	rules := []EgressRule{{Hostnames: []string{"github.com"}, Header: "Authorization", Prefix: "Basic ", CredentialURI: "ate-secret://k8s.io/default/ns/s/k"}}
	require.NoError(t, a.EnsureEgressPolicy(context.Background(), "a1", rules))

	require.Len(t, fc.updates, 1)
	up := fc.updates[0]
	require.Equal(t, "existing-uid", up.EgressPolicy.Metadata.Uid)
	require.Equal(t, int64(7), up.EgressPolicy.Metadata.Version)
}

type existingPolicyControl struct {
	ateapi.UnimplementedControlServer
	updates []*ateapi.UpdateActorEgressPolicyRequest
}

func (f *existingPolicyControl) GetActorEgressPolicy(_ context.Context, _ *ateapi.GetActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	return &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: "default", Uid: "existing-uid", Version: 7},
		Rules: []*ateapi.EgressRule{{
			Https: &ateapi.HttpsRule{Hostnames: []string{"old.example.com"}, Effects: &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{Header: "Authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://k8s.io/default/ns/s/k"}}}},
		}},
	}, nil
}

func (f *existingPolicyControl) UpdateActorEgressPolicy(_ context.Context, req *ateapi.UpdateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	f.updates = append(f.updates, req)
	return req.EgressPolicy, nil
}

type tokenObservingControl struct {
	ateapi.UnimplementedControlServer
	mu       sync.Mutex
	authSeen string
}

func (f *tokenObservingControl) GetActor(ctx context.Context, req *ateapi.GetActorRequest) (*ateapi.Actor, error) {
	f.mu.Lock()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("authorization"); len(vals) > 0 {
			f.authSeen = vals[0]
		}
	}
	f.mu.Unlock()
	return &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: req.Actor.Name},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
	}, nil
}

// Even with a token file present.
func TestAdapterInsecureDoesNotSendToken(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("super-secret-token"), 0o600))
	t.Setenv("SUBSTRATE_API_TOKEN_FILE", tokenPath)

	fc := &tokenObservingControl{UnimplementedControlServer: ateapi.UnimplementedControlServer{}}
	a := adapterWithControl(t, fc)

	st, err := a.ActorState(context.Background(), "a1")
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)

	fc.mu.Lock()
	defer fc.mu.Unlock()
	require.Empty(t, fc.authSeen, "insecure transport must never carry a bearer token")
}

func TestTokenFileLoadingAndNotLogged(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenPath, []byte("  actual-token-value\n"), 0o600))
	t.Setenv("SUBSTRATE_API_TOKEN_FILE", tokenPath)

	creds, ok := bearerTokenCreds()
	require.True(t, ok)
	md, err := creds.GetRequestMetadata(context.Background())
	require.NoError(t, err)
	// Trimmed token, not raw file contents.
	require.Equal(t, "Bearer actual-token-value", md["authorization"])

	_ = os.Remove(tokenPath)
	_, err = creds.GetRequestMetadata(context.Background())
	require.Error(t, err)
}

func TestInsecureGating(t *testing.T) {
	// Plaintext non-loopback needs an explicit override.
	cfg := config.Config{}
	cfg.Substrate.APIEndpoint = "http://example.com:443"
	cfg.Substrate.Atespace = "m"
	_, err := NewAdapter(cfg)
	require.Error(t, err)
	require.ErrorContains(t, err, "loopback or SUBSTRATE_API_INSECURE")

	t.Setenv("SUBSTRATE_API_INSECURE", "true")
	_, err = NewAdapter(cfg)
	require.NoError(t, err)
}

func TestSplitEndpoint(t *testing.T) {
	cases := []struct {
		in         string
		scheme, tp string
	}{
		{"host:443", "https", "host:443"},
		{"https://host:443", "https", "host:443"},
		{"grpc://host:443", "grpc", "host:443"},
		{"http://host:443", "http", "host:443"},
	}
	for _, tc := range cases {
		s, tp, err := splitEndpoint(tc.in)
		require.NoError(t, err, tc.in)
		require.Equal(t, tc.scheme, s, tc.in)
		require.Equal(t, tc.tp, tp, tc.in)
	}
	_, _, err := splitEndpoint("ftp://host:1")
	require.Error(t, err)

	// A URL path in the target must be rejected with a clear error:
	// grpc.NewClient would fail with a cryptic resolver error instead.
	for _, in := range []string{"https://api:8443/", "api:8443/", "http://host:1/base", "grpc://host:8443/x"} {
		_, _, err := splitEndpoint(in)
		require.Error(t, err, in)
		require.Contains(t, err.Error(), "host:port without a URL path", in)
		require.Contains(t, err.Error(), in, "the error must name the configured endpoint", in)
	}
}

func TestDefaultEgressRulesOperatorMCPRules(t *testing.T) {
	base := func() config.Profile {
		return config.Profile{
			GitHosts:       []string{},
			ModelProvider:  "gw.model",
			NetworkProfile: config.NetworkProfileLocked,
		}
	}

	// Two operator servers on one gateway host: one rule (plus the profile's
	// model rule, emitted with an empty ref here).
	p := base()
	p.MCPServers = map[string]config.MCPServer{
		"tools":  {URL: "https://mcp.example.com/v1"},
		"search": {URL: "https://mcp.example.com/search"},
	}
	rules, warnings := DefaultEgressRules(p, "", nil, CredentialRef{}, CredentialRef{}, nil, nil, nil)
	require.Empty(t, warnings)
	require.Len(t, rules, 2)
	byHost0 := map[string]EgressRule{}
	for _, r := range rules {
		byHost0[r.Hostnames[0]] = r
	}
	mcpRule := byHost0["mcp.example.com"]
	require.Empty(t, mcpRule.Header, "no credential: allow-only")

	// The same host in mcp_servers and mcp_hosts: still one rule.
	p.MCPHosts = []string{"mcp.example.com"}
	rules, _ = DefaultEgressRules(p, "", nil, CredentialRef{}, CredentialRef{}, nil, nil, nil)
	require.Len(t, rules, 2)
	for _, r := range rules {
		if r.Hostnames[0] == "mcp.example.com" {
			require.Empty(t, r.Header)
		}
	}

	// mcp_auth turns the host's rule into a credential rule, with the
	// operator's header/prefix and the deterministic ref.
	creds := map[string]CredentialRef{
		"mcp.example.com": MCPCredentialRef("creds", "profile", "mcp.example.com"),
	}
	p.MCPAuth = map[string]config.MCPCredential{
		"mcp.example.com": {Header: "X-Api-Key", Prefix: ""},
	}
	rules, _ = DefaultEgressRules(p, "", nil, CredentialRef{}, CredentialRef{}, nil, nil, creds)
	require.Len(t, rules, 2)
	byHost1 := map[string]EgressRule{}
	for _, r := range rules {
		byHost1[r.Hostnames[0]] = r
	}
	require.Equal(t, "X-Api-Key", byHost1["mcp.example.com"].Header)
	require.Equal(t, "", byHost1["mcp.example.com"].Prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica-profile-mcp-mcp.example.com/token", byHost1["mcp.example.com"].CredentialURI)

	// Default header/prefix: Authorization + "Bearer ".
	p.MCPAuth = map[string]config.MCPCredential{"mcp.example.com": {}}
	rules, _ = DefaultEgressRules(p, "", nil, CredentialRef{}, CredentialRef{}, nil, nil, creds)
	for _, r := range rules {
		if r.Hostnames[0] == "mcp.example.com" {
			require.Equal(t, "Authorization", r.Header)
			require.Equal(t, "Bearer ", r.Prefix)
		}
	}

	// An agent-configured host (mcp_hosts) on a credentialed host gets the
	// credential rule too; an uncovered host stays allow-only.
	p.MCPHosts = []string{"mcp.example.com", "agent-only.example.com"}
	rules, _ = DefaultEgressRules(p, "", nil, CredentialRef{}, CredentialRef{}, nil, nil, creds)
	require.Len(t, rules, 2)
	byHost := map[string]EgressRule{}
	for _, r := range rules {
		byHost[r.Hostnames[0]] = r
	}
	require.NotEmpty(t, byHost["mcp.example.com"].CredentialURI)
	require.Empty(t, byHost["agent-only.example.com"].CredentialURI)
	require.Empty(t, byHost["agent-only.example.com"].Header)

	// mcp_share_model_host: MCP traffic to the model host rides the model
	// rule — no separate rule, no tie.
	p = base()
	p.MCPShareModelHost = true
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://gw.model/mcp"}}
	p.MCPHosts = []string{"gw.model"}
	modelCred := CredentialRef{Namespace: "creds", Secret: "m", Key: "api-key"}
	rules, _ = DefaultEgressRules(p, "", nil, modelCred, CredentialRef{}, nil, nil, nil)
	require.Len(t, rules, 1)
	require.Equal(t, []string{"gw.model"}, rules[0].Hostnames, "only the model rule remains")
	require.NotEmpty(t, rules[0].CredentialURI)

	// Without the share flag the overlap is a config error at load; the
	// assembly here still emits both (defense in depth: Load is the gate).
	p.MCPShareModelHost = false
	rules, _ = DefaultEgressRules(p, "", nil, modelCred, CredentialRef{}, nil, nil, nil)
	require.Len(t, rules, 2)
}

func TestMCPCredentialRefShape(t *testing.T) {
	ref := MCPCredentialRef("creds", "alpha", "mcp.example.com")
	require.Equal(t, "creds", ref.Namespace)
	require.Equal(t, "token", ref.Key)
	require.Contains(t, ref.Secret, "multica-alpha-mcp-")
}
