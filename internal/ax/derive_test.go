package ax

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/config"
)

// ruleFields flattens one derived https rule into hostname, replaced header
// ("" when allow-only), value prefix, and credential URI.
func ruleFields(r *ateapipb.EgressRule) (hostname, header, prefix, uri string) {
	https := r.GetHttps()
	headers := https.GetEffects().GetReplaceHeaders()
	if len(headers) == 0 {
		return https.GetHostnames()[0], "", "", ""
	}
	return https.GetHostnames()[0], headers[0].GetHeader(), headers[0].GetPrefix(), headers[0].GetCredentialUri()
}

// ruleFor returns the rule selecting host.
func ruleFor(t *testing.T, rules []*ateapipb.EgressRule, host string) *ateapipb.EgressRule {
	t.Helper()
	for _, r := range rules {
		if slices.Contains(config.EgressRuleHostnames(r), host) {
			return r
		}
	}
	t.Fatalf("no rule for host %q", host)
	return nil
}

// passThroughHosts collects the allow-only hosts of a rule set.
func passThroughHosts(rules []*ateapipb.EgressRule) map[string]bool {
	hosts := map[string]bool{}
	for _, r := range rules {
		if len(r.GetHttps().GetEffects().GetReplaceHeaders()) == 0 {
			for _, h := range r.GetHttps().GetHostnames() {
				hosts[h] = true
			}
		}
	}
	return hosts
}

// uniqueHosts asserts that no hostname appears in two rules.
func uniqueHosts(t *testing.T, rules []*ateapipb.EgressRule) {
	t.Helper()
	counts := map[string]int{}
	for _, r := range rules {
		hosts := config.EgressRuleHostnames(r)
		require.Len(t, hosts, 1)
		counts[hosts[0]]++
	}
	for host, n := range counts {
		require.Equal(t, 1, n, "host %q must appear in exactly one rule", host)
	}
}

// The Multica rule carries the server URL's non-default https port.
func TestDeriveGatewayRulesMulticaPort(t *testing.T) {
	derive := func(port int32) *ateapipb.EgressRule {
		t.Helper()
		rules, err := DeriveGatewayRules(RulesInput{
			Profile:             config.Profile{NetworkProfile: config.NetworkProfileLocked},
			MulticaHost:         "multica.example.com",
			MulticaPort:         port,
			TaskTokenCredential: SecretRef{Namespace: "creds", Secret: "multica", Key: "token"},
		})
		require.NoError(t, err)
		return ruleFor(t, rules, "multica.example.com")
	}

	r := derive(8443)
	require.Equal(t, []int32{8443}, r.GetHttps().GetPorts().GetNumbers())
	headers := r.GetHttps().GetEffects().GetReplaceHeaders()
	require.Len(t, headers, 1)
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica/token", headers[0].GetCredentialUri())

	require.Nil(t, derive(0).GetHttps().GetPorts(), "the default port needs no Ports")
}

func TestDeriveGatewayRulesShape(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			GitHosts:       []string{"github.com", "api.github.com"},
			ModelProvider:  "anthropic",
			NetworkProfile: config.NetworkProfileLocked,
		},
		MulticaHost: "multica.example.com",
		GitCredentials: map[string]SecretRef{
			"github.com":     {Namespace: "creds", Secret: "git-github", Key: "token"},
			"api.github.com": {Namespace: "creds", Secret: "git-github-api", Key: "token"},
		},
		ModelCredential:     SecretRef{Namespace: "creds", Secret: "anthropic", Key: "key"},
		TaskTokenCredential: SecretRef{Namespace: "creds", Secret: "multica", Key: "token"},
	})
	require.NoError(t, err)

	require.Len(t, rules, 4)
	want := [][4]string{ // hostname, header, prefix, credential URI
		{"github.com", "Authorization", "Basic ", "ate-secret://k8s.io/default/creds/git-github/token"},
		{"api.github.com", "Authorization", "Basic ", "ate-secret://k8s.io/default/creds/git-github-api/token"},
		{"api.anthropic.com", "x-api-key", "", "ate-secret://k8s.io/default/creds/anthropic/key"},
		{"multica.example.com", "Authorization", "Bearer ", "ate-secret://k8s.io/default/creds/multica/token"},
	}
	for i, r := range rules {
		host, header, prefix, uri := ruleFields(r)
		require.Equal(t, want[i][0], host, "rule %d hostname", i)
		require.Equal(t, want[i][1], header, "rule %d header", i)
		require.Equal(t, want[i][2], prefix, "rule %d prefix", i)
		require.Equal(t, want[i][3], uri, "rule %d credential URI", i)
	}
}

func TestDeriveGatewayRulesGitCredentialState(t *testing.T) {
	base := func(git map[string]SecretRef) RulesInput {
		return RulesInput{
			Profile: config.Profile{
				GitHosts:       []string{"github.com"},
				ModelProvider:  "anthropic",
				NetworkProfile: config.NetworkProfileLocked,
			},
			GitCredentials:      git,
			ModelCredential:     SecretRef{Namespace: "creds", Secret: "m", Key: "k"},
			TaskTokenCredential: SecretRef{Namespace: "creds", Secret: "t", Key: "k"},
		}
	}

	rules, err := DeriveGatewayRules(base(map[string]SecretRef{
		"github.com": {Namespace: "creds", Secret: "git-github", Key: "token"},
	}))
	require.NoError(t, err)
	host, header, prefix, uri := ruleFields(ruleFor(t, rules, "github.com"))
	require.Equal(t, "github.com", host)
	require.Equal(t, "Authorization", header)
	require.Equal(t, "Basic ", prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/git-github/token", uri)

	// git_auth overrides the header and prefix.
	in := base(map[string]SecretRef{"github.com": {Namespace: "creds", Secret: "git-github", Key: "token"}})
	in.Profile.GitAuth = map[string]config.HostAuth{"github.com": {Header: "X-Git-Token", Prefix: "Token "}}
	rules, err = DeriveGatewayRules(in)
	require.NoError(t, err)
	_, header, prefix, _ = ruleFields(ruleFor(t, rules, "github.com"))
	require.Equal(t, "X-Git-Token", header)
	require.Equal(t, "Token ", prefix)

	for name, git := range map[string]map[string]SecretRef{
		"absent": nil,
		"empty":  {},
		"zero":   {"github.com": {}},
	} {
		rules, err := DeriveGatewayRules(base(git))
		require.NoError(t, err, name)
		host, header, prefix, uri := ruleFields(ruleFor(t, rules, "github.com"))
		require.Equal(t, "github.com", host, name)
		require.Empty(t, header, name)
		require.Empty(t, prefix, name)
		require.Empty(t, uri, name)
	}
}

func TestModelAuthHeader(t *testing.T) {
	tests := []struct {
		provider   string
		wantHeader string
		wantPrefix string
	}{
		{"anthropic", "x-api-key", ""},
		{"Anthropic-beta", "x-api-key", ""},
		{"google", "x-goog-api-key", ""},
		{"gemini", "x-goog-api-key", ""},
		{"google-vertex", "x-goog-api-key", ""},
		{"openai", "Authorization", "Bearer "},
		{"models.example.com", "Authorization", "Bearer "},
		{"", "Authorization", "Bearer "},
	}
	for _, tt := range tests {
		header, prefix := ModelAuthHeader(tt.provider)
		require.Equal(t, tt.wantHeader, header, tt.provider)
		require.Equal(t, tt.wantPrefix, prefix, tt.provider)
	}
}

func TestDeriveGatewayRulesModelAuthPerProvider(t *testing.T) {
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
		rules, err := DeriveGatewayRules(RulesInput{
			Profile:         config.Profile{ModelProvider: tt.provider, NetworkProfile: config.NetworkProfileLocked},
			ModelCredential: SecretRef{Namespace: "c", Secret: "s", Key: "k"},
		})
		require.NoError(t, err, tt.provider)
		require.Len(t, rules, 1, tt.provider)
		host, header, prefix, uri := ruleFields(rules[0])
		require.Equal(t, tt.host, host, tt.provider)
		require.Equal(t, tt.header, header, tt.provider)
		require.Equal(t, tt.prefix, prefix, tt.provider)
		require.Equal(t, "ate-secret://k8s.io/default/c/s/k", uri, tt.provider)
	}
}

func TestDeriveGatewayRulesOverrides(t *testing.T) {
	tests := []struct {
		name       string
		profile    config.Profile
		wantHeader string
		wantPrefix string
	}{
		{
			"explicit header",
			config.Profile{ModelProvider: "anthropic", ModelAuthHeader: "x-tenant-key", NetworkProfile: config.NetworkProfileLocked},
			"x-tenant-key", "",
		},
		{
			"explicit prefix",
			config.Profile{ModelProvider: "openai", ModelAuthPrefix: "Token ", NetworkProfile: config.NetworkProfileLocked},
			"Authorization", "Token ",
		},
		{
			"explicit header and prefix",
			config.Profile{ModelProvider: "google", ModelAuthHeader: "x-custom", ModelAuthPrefix: "Key ", NetworkProfile: config.NetworkProfileLocked},
			"x-custom", "Key ",
		},
	}
	for _, tt := range tests {
		rules, err := DeriveGatewayRules(RulesInput{
			Profile:         tt.profile,
			ModelCredential: SecretRef{Namespace: "c", Secret: "s", Key: "k"},
		})
		require.NoError(t, err, tt.name)
		_, header, prefix, _ := ruleFields(ruleFor(t, rules, tt.profile.ModelHost()))
		require.Equal(t, tt.wantHeader, header, tt.name)
		require.Equal(t, tt.wantPrefix, prefix, tt.name)
	}
}

func TestDeriveGatewayRulesUnknownProvider(t *testing.T) {
	// An unrecognized provider derives no model rule.
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			GitHosts:       []string{"github.com", "gitlab.com"},
			ModelProvider:  "unknownvendor",
			NetworkProfile: config.NetworkProfileLocked,
		},
		GitCredentials:      map[string]SecretRef{"github.com": {Namespace: "cr", Secret: "g", Key: "t"}},
		ModelCredential:     SecretRef{Namespace: "cr", Secret: "m", Key: "t"},
		TaskTokenCredential: SecretRef{Namespace: "cr", Secret: "mc", Key: "t"},
	})
	require.NoError(t, err)

	require.Len(t, rules, 2)
	host, header, prefix, uri := ruleFields(rules[0])
	require.Equal(t, "github.com", host)
	require.Equal(t, "Authorization", header)
	require.Equal(t, "Basic ", prefix)
	require.NotEmpty(t, uri)
	host, header, _, uri = ruleFields(rules[1])
	require.Equal(t, "gitlab.com", host)
	require.Empty(t, header)
	require.Empty(t, uri)
}

func TestDeriveGatewayRulesDeveloperPresetIsDefault(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{
		Profile:         config.Profile{ModelProvider: "anthropic"},
		ModelCredential: SecretRef{Namespace: "c", Secret: "m", Key: "k"},
	})
	require.NoError(t, err)

	pass := passThroughHosts(rules)
	for _, host := range developerPresetHosts() {
		require.True(t, pass[host], "preset host %q must be reachable", host)
	}
	// Hosts each ecosystem's tool contacts; Substrate matches hostnames exactly.
	for ecosystem, hosts := range map[string][]string{
		"cargo": {"index.crates.io", "static.crates.io"},
		"npm":   {"registry.npmjs.org"},
		"pip":   {"pypi.org", "files.pythonhosted.org"},
		"go":    {"proxy.golang.org", "sum.golang.org"},
	} {
		for _, host := range hosts {
			require.True(t, pass[host], "%s needs %q", ecosystem, host)
		}
	}
	_, header, _, uri := ruleFields(ruleFor(t, rules, "api.anthropic.com"))
	require.Equal(t, "x-api-key", header)
	require.Equal(t, "ate-secret://k8s.io/default/c/m/k", uri)
	uniqueHosts(t, rules)
}

func TestDeriveGatewayRulesLockedEmitsNoPreset(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			GitHosts:       []string{"github.com"},
			ModelProvider:  "anthropic",
			NetworkProfile: config.NetworkProfileLocked,
		},
		MulticaHost:         "multica.example.com",
		ModelCredential:     SecretRef{Namespace: "c", Secret: "m", Key: "k"},
		TaskTokenCredential: SecretRef{Namespace: "c", Secret: "t", Key: "k"},
	})
	require.NoError(t, err)
	require.Len(t, rules, 3, "git + model + multica; locked adds no preset rules")

	for _, r := range rules {
		if len(r.GetHttps().GetEffects().GetReplaceHeaders()) == 0 {
			require.Equal(t, []string{"github.com"}, r.GetHttps().GetHostnames())
		}
	}
}

func TestDeriveGatewayRulesBlockedHostsCarveOutOfPreset(t *testing.T) {
	in := RulesInput{
		Profile: config.Profile{
			NetworkProfile: config.NetworkProfileDeveloper,
			BlockedHosts:   []string{"crates.io", "  RubyGems.ORG "},
		},
		ModelCredential: SecretRef{Namespace: "c", Secret: "m", Key: "k"},
	}
	rules, err := DeriveGatewayRules(in)
	require.NoError(t, err)
	pass := passThroughHosts(rules)
	require.NotContains(t, pass, "crates.io")
	require.NotContains(t, pass, "rubygems.org", "blocked hosts are normalized like the preset")
	require.True(t, pass["pypi.org"], "a block carves out only its own hosts")

	// A blocked host never suppresses a credentialed rule for it.
	in.Profile.GitHosts = []string{"crates.io"}
	in.GitCredentials = map[string]SecretRef{"crates.io": {Namespace: "c", Secret: "g", Key: "k"}}
	rules, err = DeriveGatewayRules(in)
	require.NoError(t, err)
	_, _, _, uri := ruleFields(ruleFor(t, rules, "crates.io"))
	require.NotEmpty(t, uri, "the credential rule survives the block")
}

func TestDeriveGatewayRulesAllowedHostsExtendAndDedupe(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			AllowedHosts: []string{"api.internal.example.com", "registry.npmjs.org", "api.internal.example.com"},
		},
		ModelCredential: SecretRef{Namespace: "c", Secret: "m", Key: "k"},
	})
	require.NoError(t, err)
	pass := passThroughHosts(rules)
	require.True(t, pass["api.internal.example.com"])
	uniqueHosts(t, rules)
}

func TestDeriveGatewayRulesPresetYieldsToCredentialedAndMCPRules(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			GitHosts:      []string{"codeload.github.com"},
			ModelProvider: "models.example.com",
			MCPHosts:      []string{"pypi.org"},
		},
		MulticaHost:         "multica.example.com",
		GitCredentials:      map[string]SecretRef{"codeload.github.com": {Namespace: "c", Secret: "g", Key: "k"}},
		ModelCredential:     SecretRef{Namespace: "c", Secret: "m", Key: "k"},
		TaskTokenCredential: SecretRef{Namespace: "c", Secret: "t", Key: "k"},
	})
	require.NoError(t, err)
	uniqueHosts(t, rules)
}

func TestDeriveGatewayRulesMCPRules(t *testing.T) {
	p := config.Profile{ModelProvider: "gw.model", NetworkProfile: config.NetworkProfileLocked}
	modelCred := SecretRef{Namespace: "creds", Secret: "m", Key: "api-key"}

	// Two servers on one host share one allow-only rule.
	p.MCPServers = map[string]config.MCPServer{
		"tools":  {URL: "https://mcp.example.com/v1"},
		"search": {URL: "https://mcp.example.com/search"},
	}
	rules, err := DeriveGatewayRules(RulesInput{Profile: p, ModelCredential: modelCred})
	require.NoError(t, err)
	require.Len(t, rules, 2)
	_, header, _, uri := ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Empty(t, header, "no credential: allow-only")
	require.Empty(t, uri)

	// The same host in mcp_servers and mcp_hosts: still one rule.
	p.MCPHosts = []string{"mcp.example.com"}
	rules, err = DeriveGatewayRules(RulesInput{Profile: p, ModelCredential: modelCred})
	require.NoError(t, err)
	require.Len(t, rules, 2)
	_, header, _, _ = ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Empty(t, header)

	p.MCPAuth = map[string]config.HostAuth{
		"mcp.example.com": {Header: "X-Api-Key"},
	}
	in := RulesInput{
		Profile:         p,
		ModelCredential: modelCred,
		MCPCredentials: map[string]SecretRef{
			"mcp.example.com": {Namespace: "creds", Secret: "multica-profile-mcp-mcp.example.com", Key: "token"},
		},
	}
	rules, err = DeriveGatewayRules(in)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	_, header, prefix, uri := ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Equal(t, "X-Api-Key", header)
	require.Equal(t, "", prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica-profile-mcp-mcp.example.com/token", uri)

	p.MCPAuth = map[string]config.HostAuth{"mcp.example.com": {}}
	in = RulesInput{
		Profile:         p,
		ModelCredential: modelCred,
		MCPCredentials: map[string]SecretRef{
			"mcp.example.com": {Namespace: "creds", Secret: "multica-profile-mcp-mcp.example.com", Key: "token"},
		},
	}
	rules, err = DeriveGatewayRules(in)
	require.NoError(t, err)
	_, header, prefix, _ = ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Equal(t, "Authorization", header)
	require.Equal(t, "Bearer ", prefix)

	p.MCPHosts = []string{"mcp.example.com", "agent-only.example.com"}
	in = RulesInput{
		Profile:         p,
		ModelCredential: modelCred,
		MCPCredentials: map[string]SecretRef{
			"mcp.example.com": {Namespace: "creds", Secret: "multica-profile-mcp-mcp.example.com", Key: "token"},
		},
	}
	rules, err = DeriveGatewayRules(in)
	require.NoError(t, err)
	require.Len(t, rules, 3)
	_, _, _, uri = ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.NotEmpty(t, uri)
	_, header, _, uri = ruleFields(ruleFor(t, rules, "agent-only.example.com"))
	require.Empty(t, header)
	require.Empty(t, uri)

	shared := config.Profile{
		ModelProvider:     "gw.model",
		NetworkProfile:    config.NetworkProfileLocked,
		MCPShareModelHost: true,
		MCPServers:        map[string]config.MCPServer{"tools": {URL: "https://gw.model/mcp"}},
		MCPHosts:          []string{"gw.model"},
	}
	rules, err = DeriveGatewayRules(RulesInput{Profile: shared, ModelCredential: modelCred})
	require.NoError(t, err)
	require.Len(t, rules, 1)
	host, _, _, uri := ruleFields(rules[0])
	require.Equal(t, "gw.model", host, "only the model rule remains")
	require.NotEmpty(t, uri)

	// Without the share flag (a load-time error) both rules are emitted.
	shared.MCPShareModelHost = false
	rules, err = DeriveGatewayRules(RulesInput{Profile: shared, ModelCredential: modelCred})
	require.NoError(t, err)
	require.Len(t, rules, 2)
}

func TestDeriveGatewayRulesAgentCredentials(t *testing.T) {
	in := RulesInput{
		Profile: config.Profile{ModelProvider: "openai", NetworkProfile: config.NetworkProfileLocked},
		AgentCredentials: map[string]AgentCredential{
			// header/prefix defaults
			"git.internal.example.com": {Secret: SecretRef{Namespace: "creds", Secret: "agent-cred-git", Key: "token"}},
			// prefix stays empty
			"search.example.com": {Header: "X-Api-Key", Secret: SecretRef{Namespace: "creds", Secret: "agent-cred-search", Key: "token"}},
		},
		ModelCredential: SecretRef{Namespace: "creds", Secret: "m", Key: "k"},
	}
	rules, err := DeriveGatewayRules(in)
	require.NoError(t, err)

	require.Len(t, rules, 3)
	hosts := make([]string, 0, len(rules))
	for _, r := range rules {
		h, _, _, _ := ruleFields(r)
		hosts = append(hosts, h)
	}
	require.Equal(t, []string{"api.openai.com", "git.internal.example.com", "search.example.com"}, hosts)

	host, header, prefix, uri := ruleFields(ruleFor(t, rules, "git.internal.example.com"))
	require.Equal(t, "git.internal.example.com", host)
	require.Equal(t, "Authorization", header)
	require.Equal(t, "Bearer ", prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/agent-cred-git/token", uri)

	host, header, prefix, _ = ruleFields(ruleFor(t, rules, "search.example.com"))
	require.Equal(t, "search.example.com", host)
	require.Equal(t, "X-Api-Key", header)
	require.Empty(t, prefix, "a set header keeps its empty prefix")
}

// A credential rule without a Secret reference would inject nothing and let
// the request through with a placeholder; it must fail derivation instead.
func TestDeriveGatewayRulesMissingCredentialRefIsError(t *testing.T) {
	for name, in := range map[string]RulesInput{
		"model": {Profile: config.Profile{ModelProvider: "anthropic", NetworkProfile: config.NetworkProfileLocked}},
		"multica": {
			Profile:     config.Profile{NetworkProfile: config.NetworkProfileLocked},
			MulticaHost: "multica.example.com",
		},
		"mcp_auth": {
			Profile: config.Profile{
				NetworkProfile: config.NetworkProfileLocked,
				MCPHosts:       []string{"mcp.example.com"},
				MCPAuth:        map[string]config.HostAuth{"mcp.example.com": {}},
			},
		},
		"agent": {
			Profile:          config.Profile{NetworkProfile: config.NetworkProfileLocked},
			AgentCredentials: map[string]AgentCredential{"search.example.com": {}},
		},
	} {
		_, err := DeriveGatewayRules(in)
		require.ErrorContains(t, err, "no Secret reference", name)
	}
}

func TestDeriveGatewayRulesEmptySetIsError(t *testing.T) {
	_, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			ModelProvider:  "unknownvendor",
			NetworkProfile: config.NetworkProfileLocked,
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no egress rules")
}

func extraRule(https bool, hostname string) *ateapipb.EgressRule {
	if https {
		return &ateapipb.EgressRule{Https: &ateapipb.HttpsRule{Hostnames: []string{hostname}}}
	}
	return &ateapipb.EgressRule{TlsPassthrough: &ateapipb.TlsPassthroughRule{
		Hostnames: []string{hostname},
		Ports:     &ateapipb.Ports{Numbers: []int32{5432}},
	}}
}

func TestDeriveGatewayRulesExtraRules(t *testing.T) {
	base := func() RulesInput {
		return RulesInput{
			Profile: config.Profile{
				GitHosts:       []string{"github.com"},
				ModelProvider:  "anthropic",
				NetworkProfile: config.NetworkProfileDeveloper,
			},
			MulticaHost: "multica.example.com",
			GitCredentials: map[string]SecretRef{
				"github.com": {Namespace: "creds", Secret: "git-github", Key: "token"},
			},
			ModelCredential:     SecretRef{Namespace: "creds", Secret: "anthropic", Key: "key"},
			TaskTokenCredential: SecretRef{Namespace: "creds", Secret: "multica", Key: "token"},
		}
	}

	t.Run("a fragment on a new host extends the rule set", func(t *testing.T) {
		in := base()
		in.ExtraRules = []*ateapipb.EgressRule{
			extraRule(false, "db.internal.example"),
		}
		rules, err := DeriveGatewayRules(in)
		require.NoError(t, err)
		uniqueHosts(t, rules)
		require.NotEmpty(t, ruleFor(t, rules, "db.internal.example").GetTlsPassthrough().GetPorts().GetNumbers())
	})

	t.Run("a fragment takes over a preset pass-through host (extend-not-override)", func(t *testing.T) {
		// pypi.org is a developer-preset host.
		in := base()
		in.ExtraRules = []*ateapipb.EgressRule{
			extraRule(false, "pypi.org"),
		}
		rules, err := DeriveGatewayRules(in)
		require.NoError(t, err)
		uniqueHosts(t, rules)
		require.NotEmpty(t, ruleFor(t, rules, "pypi.org").GetTlsPassthrough().GetPorts().GetNumbers())
	})

	t.Run("a fragment never overrides a credential-bearing rule", func(t *testing.T) {
		for _, host := range []string{"github.com", "api.anthropic.com", "multica.example.com"} {
			in := base()
			in.ExtraRules = []*ateapipb.EgressRule{extraRule(true, host)}
			_, err := DeriveGatewayRules(in)
			require.Error(t, err, host)
			require.Contains(t, err.Error(), "never override a credential", host)
		}
	})

	t.Run("fragments merge in first-hostname then serialized order", func(t *testing.T) {
		in := base()
		in.ExtraRules = []*ateapipb.EgressRule{
			extraRule(true, "z.example.com"),
			extraRule(true, "a.example.com"),
			extraRule(false, "m.example.com"),
		}
		rules, err := DeriveGatewayRules(in)
		require.NoError(t, err)
		uniqueHosts(t, rules)
		fragmentHosts := map[string]bool{
			"z.example.com": true, "a.example.com": true, "m.example.com": true,
		}
		var got []string
		for _, r := range rules {
			for _, h := range config.EgressRuleHostnames(r) {
				if fragmentHosts[h] {
					got = append(got, h)
				}
			}
		}
		require.Equal(t, []string{"a.example.com", "m.example.com", "z.example.com"}, got)
	})

	t.Run("an invalid fragment fails the derivation", func(t *testing.T) {
		in := base()
		in.ExtraRules = []*ateapipb.EgressRule{{}}
		_, err := DeriveGatewayRules(in)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exactly one of http, https, or tlsPassthrough")
	})
}

func TestDeriveGatewayRulesExtrasSatisfyNonEmpty(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			ModelProvider:  "unknownvendor",
			NetworkProfile: config.NetworkProfileLocked,
		},
		ExtraRules: []*ateapipb.EgressRule{extraRule(true, "only.internal.example")},
	})
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "only.internal.example", rules[0].GetHttps().GetHostnames()[0])
}

// An agent credential replaces the profile's rule for its host; the Multica
// host's task token is never replaced.
func TestDeriveGatewayRulesAgentCredentialOverridesProfile(t *testing.T) {
	ref := SecretRef{Namespace: "creds", Secret: "s", Key: "k"}
	agentRef := SecretRef{Namespace: "creds", Secret: "agent", Key: "token"}
	rules, err := DeriveGatewayRules(RulesInput{
		Profile: config.Profile{
			ModelProvider:  "openai",
			NetworkProfile: config.NetworkProfileLocked,
			GitHosts:       []string{"github.com"},
			MCPServers:     map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com:8443/v1"}},
		},
		ModelCredential: ref,
		GitCredentials:  map[string]SecretRef{"github.com": ref},
		AgentCredentials: map[string]AgentCredential{
			"api.openai.com":  {Secret: agentRef},
			"github.com":      {Secret: agentRef},
			"mcp.example.com": {Secret: agentRef},
		},
	})
	require.NoError(t, err)
	require.Len(t, rules, 3)
	for _, host := range []string{"api.openai.com", "github.com", "mcp.example.com"} {
		_, header, prefix, uri := ruleFields(ruleFor(t, rules, host))
		require.Equal(t, "Authorization", header, host)
		require.Equal(t, "Bearer ", prefix, host)
		require.Equal(t, agentRef.uri(), uri, host)
	}
	require.Equal(t, []int32{443, 8443}, ruleFor(t, rules, "mcp.example.com").GetHttps().GetPorts().GetNumbers())

	_, err = DeriveGatewayRules(RulesInput{
		Profile:             config.Profile{NetworkProfile: config.NetworkProfileLocked},
		MulticaHost:         "multica.example.com",
		TaskTokenCredential: ref,
		AgentCredentials:    map[string]AgentCredential{"multica.example.com": {Secret: agentRef}},
	})
	require.ErrorContains(t, err, `host "multica.example.com" gets two credential rules`)
}

// An MCP server on a non-default port is reachable on that port; a host also
// reached on 443 keeps it.
func TestDeriveGatewayRulesMCPServerPort(t *testing.T) {
	rules, err := DeriveGatewayRules(RulesInput{Profile: config.Profile{
		NetworkProfile: config.NetworkProfileLocked,
		MCPServers: map[string]config.MCPServer{
			"a": {URL: "https://mcp.example.com:8443/v1"},
			"b": {URL: "https://both.example.com:8443/v1"},
			"c": {URL: "https://both.example.com/v1"},
			"d": {URL: "https://plain.example.com/v1"},
		},
	}})
	require.NoError(t, err)
	require.Equal(t, []int32{8443}, ruleFor(t, rules, "mcp.example.com").GetHttps().GetPorts().GetNumbers())
	require.Equal(t, []int32{443, 8443}, ruleFor(t, rules, "both.example.com").GetHttps().GetPorts().GetNumbers())
	require.Nil(t, ruleFor(t, rules, "plain.example.com").GetHttps().GetPorts())
}
