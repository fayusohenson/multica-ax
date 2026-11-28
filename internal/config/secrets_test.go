package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/egress"
)

func TestProfileSecrets(t *testing.T) {
	var cfg Config
	cfg.Credentials.Namespace = "creds"
	cfg.Endpoints = map[string]ModelEndpoint{
		"anthropic": {Type: agentapi.EndpointAnthropic},
		"or": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://openrouter.ai/api/v1",
			Auth: EndpointAuth{SecretName: "openrouter", SecretKey: "key"}},
		"or-chat": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://openrouter.ai/api/v1",
			Auth: EndpointAuth{SecretName: "openrouter", SecretKey: "key"}},
		"unused": {Type: agentapi.EndpointGoogle},
	}
	cfg.Profiles = map[string]Profile{"p": {
		ModelEndpoints: []string{"or", "anthropic", "or-chat"},
		GitHosts:       []string{"github.com", "gitlab.com"},
		GitAuth:        map[string]HostAuth{"gitlab.com": {Header: "X-Git-Token", SecretName: "gl"}},
		MCPAuth:        map[string]HostAuth{"mcp.example.com": {}, "a.example.com": {Header: "X-Key"}},
		ExtraRules: []*ateapipb.EgressRule{{Https: &ateapipb.HttpsRule{
			Hostnames: []string{"Hooks.Example.com"},
			Effects: &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{{
				Header: "X-Hook", CredentialUri: "ate-secret://k8s.io/default/creds/hooks/k",
			}}},
		}}},
	}}
	ref := func(secret, key string) egress.SecretRef {
		return egress.SecretRef{Namespace: "creds", Secret: secret, Key: key}
	}
	cred := func(header, prefix string, r egress.SecretRef) egress.Credential {
		return egress.Credential{Header: header, Prefix: prefix, Secret: r}
	}
	require.Equal(t, []CredentialSecret{
		{Kind: CredentialEndpoint, Source: "or", Hosts: []string{"openrouter.ai"}, Credential: cred("Authorization", "Bearer ", ref("openrouter", "key"))},
		{Kind: CredentialEndpoint, Source: "anthropic", Hosts: []string{"api.anthropic.com"}, Credential: cred("x-api-key", "", ref("multica-endpoint-anthropic", "api-key"))},
		{Kind: CredentialGit, Source: "github.com", Hosts: []string{"github.com"}, Credential: cred("Authorization", "Basic ", ref("multica-p-git-github.com", "token")), Optional: true},
		{Kind: CredentialGit, Source: "gitlab.com", Hosts: []string{"gitlab.com"}, Credential: cred("X-Git-Token", "", ref("gl", "token")), Optional: true},
		{Kind: CredentialMCP, Source: "a.example.com", Hosts: []string{"a.example.com"}, Credential: cred("X-Key", "", ref("multica-p-mcp-a.example.com", "token"))},
		{Kind: CredentialMCP, Source: "mcp.example.com", Hosts: []string{"mcp.example.com"}, Credential: cred("Authorization", "Bearer ", ref("multica-p-mcp-mcp.example.com", "token"))},
		{Kind: CredentialExtraRule, Hosts: []string{"hooks.example.com"}, Credential: cred("X-Hook", "", ref("hooks", "k"))},
	}, cfg.ProfileSecrets("p"), "a host shared by endpoints once")
}

func TestProfileSecretsPrefix(t *testing.T) {
	var cfg Config
	cfg.Endpoints = map[string]ModelEndpoint{"raw": {Type: agentapi.EndpointOpenAIChat, Auth: EndpointAuth{Prefix: new("")}}}
	cfg.Profiles = map[string]Profile{"p": {
		ModelEndpoints: []string{"raw"},
		GitHosts:       []string{"github.com", "gitlab.com"},
		GitAuth:        map[string]HostAuth{"github.com": {Header: "authorization"}, "gitlab.com": {Prefix: new("")}},
		MCPAuth:        map[string]HostAuth{"mcp.example.com": {Prefix: new("")}},
	}}
	var got [][2]string
	for _, s := range cfg.ProfileSecrets("p") {
		got = append(got, [2]string{s.Header, s.Prefix})
	}
	require.Equal(t, [][2]string{{"Authorization", ""}, {"authorization", "Basic "}, {"Authorization", ""}, {"Authorization", ""}}, got)
}

func TestBindingSecrets(t *testing.T) {
	got := BindingSecrets("creds", "agent-1", Binding{Credentials: []HostCredential{
		{Host: " Search.Example.com"},
		{Host: "git.example.com", Header: "X-Token", SecretName: "mine", SecretKey: "k"},
	}})
	require.Equal(t, []CredentialSecret{
		{Kind: CredentialAgent, Source: "search.example.com", Hosts: []string{"search.example.com"},
			Credential: egress.Credential{Header: "Authorization", Prefix: "Bearer ", Secret: AgentCredentialRef("creds", "agent-1", "search.example.com")}},
		{Kind: CredentialAgent, Source: "git.example.com", Hosts: []string{"git.example.com"},
			Credential: egress.Credential{Header: "X-Token", Secret: egress.SecretRef{Namespace: "creds", Secret: "mine", Key: "k"}}},
	}, got)
}

func TestSanitizeSecretName(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    string // exact match when !changed
		prefix  string // required prefix when changed
		changed bool
	}{
		{name: "already valid", in: "multica-default-git-github.com", want: "multica-default-git-github.com"},
		{name: "dots preserved", in: "a.b.c", want: "a.b.c"},
		{name: "uppercase", in: "Multica-Default", prefix: "multica-default-", changed: true},
		{name: "slash", in: "A/B", prefix: "a-b-", changed: true},
		{name: "runs collapse", in: "a///b", prefix: "a-b-", changed: true},
		{name: "trim edges", in: "..-a-b-..", prefix: "a-b-", changed: true},
		{name: "empty", in: "", prefix: "x-", changed: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeSecretName(tc.in)
			require.LessOrEqual(t, len(got), 253)
			if !tc.changed {
				require.Equal(t, tc.want, got)
				return
			}
			require.True(t, strings.HasPrefix(got, tc.prefix), "got %q, want prefix %q", got, tc.prefix)
		})
	}
}

func TestSanitizeSecretNameTruncationEmitsValidLabels(t *testing.T) {
	t.Run("long single token", func(t *testing.T) {
		in := strings.Repeat("a", 300)
		got := SanitizeSecretName(in)
		require.LessOrEqual(t, len(got), 253)
		labels := strings.Split(got, ".")
		require.Len(t, labels, 1)
		require.LessOrEqual(t, len(labels[0]), 63)
		require.Regexp(t, `^a+-[0-9a-f]{8}$`, got)
	})

	t.Run("long multi-label", func(t *testing.T) {
		in := strings.Repeat("a", 200) + "." + strings.Repeat("b", 200)
		got := SanitizeSecretName(in)
		require.LessOrEqual(t, len(got), 253)
		labels := strings.Split(got, ".")
		require.Len(t, labels, 2)
		for _, label := range labels {
			require.NotEmpty(t, label)
			require.LessOrEqual(t, len(label), 63)
		}
		// The deterministic hash suffix stays inside the final label.
		require.Regexp(t, `^b+-[0-9a-f]{8}$`, labels[len(labels)-1])
	})
}

func TestSanitizeSecretNameDistinguishesCollisions(t *testing.T) {
	a := SanitizeSecretName("A/B")
	b := SanitizeSecretName("a-b")
	require.NotEqual(t, a, b, "sanitized names that changed carry a hash suffix")
	require.Equal(t, "a-b", b, "an already-valid name is unchanged")

	// Shortening is also a normalization: 70 and 63 "a"s must not collide.
	long := SanitizeSecretName(strings.Repeat("a", 70))
	fits := SanitizeSecretName(strings.Repeat("a", 63))
	require.NotEqual(t, fits, long)
	require.Regexp(t, `^a+-[0-9a-f]{8}$`, long)
	require.LessOrEqual(t, len(strings.Split(long, ".")[0]), 63)
}

// Empty labels are invalid in a DNS-1123 subdomain, so repeated dots collapse.
func TestSanitizeSecretNameCollapsesRepeatedDots(t *testing.T) {
	got := SanitizeSecretName("a..b")
	require.NotEqual(t, "a..b", got)
	require.Regexp(t, `^a\.b-[0-9a-f]{8}$`, got)
}

func TestCredentialRefs(t *testing.T) {
	git := GitCredentialRef("creds", "default", "github.com")
	require.Equal(t, egress.SecretRef{Namespace: "creds", Secret: "multica-default-git-github.com", Key: "token"}, git)

	require.Equal(t, egress.SecretRef{Namespace: "creds", Secret: "multica-endpoint-openrouter", Key: "api-key"},
		EndpointCredentialRef("creds", "openrouter"))
	odd := EndpointCredentialRef("creds", "Open Router")
	require.True(t, strings.HasPrefix(odd.Secret, "multica-endpoint-open-router-"), odd.Secret)

	task := TaskTokenCredentialRef("creds", "multica-issue-issue-1")
	require.Equal(t, egress.SecretRef{
		Namespace: "creds",
		Secret:    "multica-task-token-multica-issue-issue-1",
		Key:       "token",
	}, task)

	require.Equal(t, egress.SecretRef{Namespace: "creds", Secret: "multica-alpha-mcp-mcp.example.com", Key: "token"},
		MCPCredentialRef("creds", "alpha", "mcp.example.com"))
}
