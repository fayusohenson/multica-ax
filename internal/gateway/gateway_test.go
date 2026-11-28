package gateway

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/egress"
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

func endpointCreds(host string, ref egress.SecretRef) map[string]egress.Credential {
	header, prefix := "Authorization", "Bearer "
	if host == "api.anthropic.com" {
		header, prefix = "x-api-key", ""
	}
	return map[string]egress.Credential{host: {Header: header, Prefix: prefix, Secret: ref}}
}

func bearer(ref egress.SecretRef) egress.Credential {
	return egress.Credential{Header: "Authorization", Prefix: "Bearer ", Secret: ref}
}

// gitCreds gives each git host's Secret the default git header.
func gitCreds(refs map[string]egress.SecretRef) map[string]egress.Credential {
	out := map[string]egress.Credential{}
	for host, ref := range refs {
		out[host] = egress.Credential{Header: "Authorization", Prefix: "Basic ", Secret: ref}
	}
	return out
}

func deriveRules(in RulesInput) ([]*ateapipb.EgressRule, error) {
	d, err := Derive(in)
	return d.Rules, err
}

func ruleFor(t *testing.T, rules []*ateapipb.EgressRule, host string) *ateapipb.EgressRule {
	t.Helper()
	for _, r := range rules {
		if slices.Contains(egress.RuleHostnames(r), host) {
			return r
		}
	}
	t.Fatalf("no rule for host %q", host)
	return nil
}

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

func uniqueHosts(t *testing.T, rules []*ateapipb.EgressRule) {
	t.Helper()
	counts := map[string]int{}
	for _, r := range rules {
		hosts := egress.RuleHostnames(r)
		require.Len(t, hosts, 1)
		counts[hosts[0]]++
	}
	for host, n := range counts {
		require.Equal(t, 1, n, "host %q must appear in exactly one rule", host)
	}
}

// The Multica rule carries the server URL's non-default https port.
func TestDeriveRulesMulticaPort(t *testing.T) {
	derive := func(port int32) *ateapipb.EgressRule {
		t.Helper()
		rules, err := deriveRules(RulesInput{
			Locked:      true,
			MulticaHost: "multica.example.com",
			MulticaPort: port,
			TaskToken:   egress.SecretRef{Namespace: "creds", Secret: "multica", Key: "token"},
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

func TestDeriveRulesShape(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		GitHosts:    []string{"github.com", "api.github.com"},
		Locked:      true,
		MulticaHost: "multica.example.com",
		GitCredentials: gitCreds(map[string]egress.SecretRef{
			"github.com":     {Namespace: "creds", Secret: "git-github", Key: "token"},
			"api.github.com": {Namespace: "creds", Secret: "git-github-api", Key: "token"},
		}),
		EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "creds", Secret: "anthropic", Key: "key"}),
		TaskToken:           egress.SecretRef{Namespace: "creds", Secret: "multica", Key: "token"},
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

func TestDeriveRulesGitCredentialState(t *testing.T) {
	base := func(git map[string]egress.SecretRef) RulesInput {
		return RulesInput{
			GitHosts:            []string{"github.com"},
			Locked:              true,
			GitCredentials:      gitCreds(git),
			EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "creds", Secret: "m", Key: "k"}),
			TaskToken:           egress.SecretRef{Namespace: "creds", Secret: "t", Key: "k"},
		}
	}

	rules, err := deriveRules(base(map[string]egress.SecretRef{
		"github.com": {Namespace: "creds", Secret: "git-github", Key: "token"},
	}))
	require.NoError(t, err)
	host, header, prefix, uri := ruleFields(ruleFor(t, rules, "github.com"))
	require.Equal(t, "github.com", host)
	require.Equal(t, "Authorization", header)
	require.Equal(t, "Basic ", prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/git-github/token", uri)

	for name, git := range map[string]map[string]egress.SecretRef{
		"absent": nil,
		"empty":  {},
		"zero":   {"github.com": {}},
	} {
		rules, err := deriveRules(base(git))
		require.NoError(t, err, name)
		host, header, prefix, uri := ruleFields(ruleFor(t, rules, "github.com"))
		require.Equal(t, "github.com", host, name)
		require.Empty(t, header, name)
		require.Empty(t, prefix, name)
		require.Empty(t, uri, name)
	}
}

func TestDeriveRulesNoEndpoints(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		GitHosts:       []string{"github.com", "gitlab.com"},
		Locked:         true,
		GitCredentials: gitCreds(map[string]egress.SecretRef{"github.com": {Namespace: "cr", Secret: "g", Key: "t"}}),
		TaskToken:      egress.SecretRef{Namespace: "cr", Secret: "mc", Key: "t"},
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

func TestDeriveRulesDeveloperPresetIsDefault(t *testing.T) {
	rules, err := deriveRules(RulesInput{

		EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "c", Secret: "m", Key: "k"}),
	})
	require.NoError(t, err)

	pass := passThroughHosts(rules)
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

func TestDeriveRulesLockedEmitsNoPreset(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		GitHosts:            []string{"github.com"},
		Locked:              true,
		MulticaHost:         "multica.example.com",
		EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "c", Secret: "m", Key: "k"}),
		TaskToken:           egress.SecretRef{Namespace: "c", Secret: "t", Key: "k"},
	})
	require.NoError(t, err)
	require.Len(t, rules, 3, "git + model + multica; locked adds no preset rules")

	for _, r := range rules {
		if len(r.GetHttps().GetEffects().GetReplaceHeaders()) == 0 {
			require.Equal(t, []string{"github.com"}, r.GetHttps().GetHostnames())
		}
	}
}

func TestDeriveRulesBlockedHostsCarveOutOfPreset(t *testing.T) {
	in := RulesInput{
		BlockedHosts:        []string{"crates.io", "  RubyGems.ORG "},
		EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "c", Secret: "m", Key: "k"}),
	}
	rules, err := deriveRules(in)
	require.NoError(t, err)
	pass := passThroughHosts(rules)
	require.NotContains(t, pass, "crates.io")
	require.NotContains(t, pass, "rubygems.org", "blocked hosts are normalized like the preset")
	require.True(t, pass["pypi.org"], "a block carves out only its own hosts")

	// A blocked host never suppresses a credentialed rule for it.
	in.GitHosts = []string{"crates.io"}
	in.GitCredentials = gitCreds(map[string]egress.SecretRef{"crates.io": {Namespace: "c", Secret: "g", Key: "k"}})
	rules, err = deriveRules(in)
	require.NoError(t, err)
	_, _, _, uri := ruleFields(ruleFor(t, rules, "crates.io"))
	require.NotEmpty(t, uri, "the credential rule survives the block")
}

func TestDeriveRulesAllowedHostsExtendAndDedupe(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		AllowedHosts:        []string{"api.internal.example.com", "registry.npmjs.org", "api.internal.example.com"},
		EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "c", Secret: "m", Key: "k"}),
	})
	require.NoError(t, err)
	pass := passThroughHosts(rules)
	require.True(t, pass["api.internal.example.com"])
	uniqueHosts(t, rules)
}

func TestDeriveRulesPresetYieldsToCredentialedAndMCPRules(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		GitHosts:            []string{"codeload.github.com"},
		MCPHosts:            []string{"pypi.org"},
		MulticaHost:         "multica.example.com",
		GitCredentials:      gitCreds(map[string]egress.SecretRef{"codeload.github.com": {Namespace: "c", Secret: "g", Key: "k"}}),
		EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "c", Secret: "m", Key: "k"}),
		TaskToken:           egress.SecretRef{Namespace: "c", Secret: "t", Key: "k"},
	})
	require.NoError(t, err)
	uniqueHosts(t, rules)
}

func TestDeriveRulesMCPRules(t *testing.T) {
	modelCred := endpointCreds("gw.model", egress.SecretRef{Namespace: "creds", Secret: "m", Key: "api-key"})
	// Two servers on one host share one allow-only rule.
	p := RulesInput{
		Locked:              true,
		MCPServerURLs:       []string{"https://mcp.example.com/search", "https://mcp.example.com/v1"},
		EndpointCredentials: modelCred,
	}
	rules, err := deriveRules(p)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	_, header, _, uri := ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Empty(t, header, "no credential: allow-only")
	require.Empty(t, uri)

	// The same host in mcp_servers and mcp_hosts: still one rule.
	p.MCPHosts = []string{"mcp.example.com"}
	rules, err = deriveRules(p)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	_, header, _, _ = ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Empty(t, header)

	mcpRef := egress.SecretRef{Namespace: "creds", Secret: "multica-profile-mcp-mcp.example.com", Key: "token"}
	in := p
	in.MCPCredentials = map[string]egress.Credential{"mcp.example.com": {Header: "X-Api-Key", Secret: mcpRef}}
	rules, err = deriveRules(in)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	_, header, prefix, uri := ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.Equal(t, "X-Api-Key", header)
	require.Equal(t, "", prefix)
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica-profile-mcp-mcp.example.com/token", uri)

	in.MCPHosts = []string{"mcp.example.com", "agent-only.example.com"}
	in.MCPCredentials = map[string]egress.Credential{"mcp.example.com": bearer(mcpRef)}
	rules, err = deriveRules(in)
	require.NoError(t, err)
	require.Len(t, rules, 3)
	_, _, _, uri = ruleFields(ruleFor(t, rules, "mcp.example.com"))
	require.NotEmpty(t, uri)
	_, header, _, uri = ruleFields(ruleFor(t, rules, "agent-only.example.com"))
	require.Empty(t, header)
	require.Empty(t, uri)

	shared := RulesInput{
		Locked:              true,
		MCPShareModelHost:   true,
		MCPServerURLs:       []string{"https://gw.model/mcp"},
		MCPHosts:            []string{"gw.model"},
		EndpointCredentials: modelCred,
	}
	rules, err = deriveRules(shared)
	require.NoError(t, err)
	require.Len(t, rules, 1)
	host, _, _, uri := ruleFields(rules[0])
	require.Equal(t, "gw.model", host, "only the model rule remains")
	require.NotEmpty(t, uri)

	// Without the share flag (a load-time error) both rules are emitted.
	shared.MCPShareModelHost = false
	rules, err = deriveRules(shared)
	require.NoError(t, err)
	require.Len(t, rules, 2)
}

func TestDeriveRulesAgentCredentials(t *testing.T) {
	in := RulesInput{
		Locked: true,
		AgentCredentials: map[string]egress.Credential{
			"git.internal.example.com": bearer(egress.SecretRef{Namespace: "creds", Secret: "agent-cred-git", Key: "token"}),
			"search.example.com":       {Header: "X-Api-Key", Secret: egress.SecretRef{Namespace: "creds", Secret: "agent-cred-search", Key: "token"}},
		},
		EndpointCredentials: endpointCreds("api.openai.com", egress.SecretRef{Namespace: "creds", Secret: "m", Key: "k"}),
	}
	rules, err := deriveRules(in)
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
	require.Empty(t, prefix)
}

// A credential rule without a Secret reference would inject nothing and let
// the request through with a placeholder; it must fail derivation instead.
func TestDeriveRulesMissingCredentialRefIsError(t *testing.T) {
	for name, in := range map[string]RulesInput{
		"endpoint": {
			Locked:              true,
			EndpointCredentials: map[string]egress.Credential{"api.anthropic.com": {Header: "x-api-key"}},
		},
		"multica": {
			Locked:      true,
			MulticaHost: "multica.example.com",
		},
		"mcp_auth": {
			Locked:         true,
			MCPHosts:       []string{"mcp.example.com"},
			MCPCredentials: map[string]egress.Credential{"mcp.example.com": {Header: "Authorization"}},
		},
		"agent": {
			Locked:           true,
			AgentCredentials: map[string]egress.Credential{"search.example.com": {}},
		},
	} {
		_, err := deriveRules(in)
		require.ErrorContains(t, err, "no Secret reference", name)
	}
}

func TestDeriveRulesEmptySetIsError(t *testing.T) {
	_, err := deriveRules(RulesInput{
		Locked: true,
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

func TestDeriveRulesExtraRules(t *testing.T) {
	base := func() RulesInput {
		return RulesInput{
			GitHosts:    []string{"github.com"},
			MulticaHost: "multica.example.com",
			GitCredentials: gitCreds(map[string]egress.SecretRef{
				"github.com": {Namespace: "creds", Secret: "git-github", Key: "token"},
			}),
			EndpointCredentials: endpointCreds("api.anthropic.com", egress.SecretRef{Namespace: "creds", Secret: "anthropic", Key: "key"}),
			TaskToken:           egress.SecretRef{Namespace: "creds", Secret: "multica", Key: "token"},
		}
	}

	t.Run("a fragment on a new host extends the rule set", func(t *testing.T) {
		in := base()
		in.ExtraRules = []*ateapipb.EgressRule{
			extraRule(false, "db.internal.example"),
		}
		rules, err := deriveRules(in)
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
		rules, err := deriveRules(in)
		require.NoError(t, err)
		uniqueHosts(t, rules)
		require.NotEmpty(t, ruleFor(t, rules, "pypi.org").GetTlsPassthrough().GetPorts().GetNumbers())
	})

	t.Run("a fragment never overrides a credential-bearing rule", func(t *testing.T) {
		for _, host := range []string{"github.com", "api.anthropic.com", "multica.example.com"} {
			in := base()
			in.ExtraRules = []*ateapipb.EgressRule{extraRule(true, host)}
			_, err := deriveRules(in)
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
		rules, err := deriveRules(in)
		require.NoError(t, err)
		uniqueHosts(t, rules)
		fragmentHosts := map[string]bool{
			"z.example.com": true, "a.example.com": true, "m.example.com": true,
		}
		var got []string
		for _, r := range rules {
			for _, h := range egress.RuleHostnames(r) {
				if fragmentHosts[h] {
					got = append(got, h)
				}
			}
		}
		require.Equal(t, []string{"a.example.com", "m.example.com", "z.example.com"}, got)
	})

	t.Run("a fragment never drops another fragment", func(t *testing.T) {
		in := base()
		wide := &ateapipb.EgressRule{Https: &ateapipb.HttpsRule{Hostnames: []string{"a.example.com", "b.example.com"}}}
		in.ExtraRules = []*ateapipb.EgressRule{wide, extraRule(true, "b.example.com")}
		rules, err := deriveRules(in)
		require.NoError(t, err)
		require.Contains(t, rules, wide)
	})
}

func TestDeriveRulesExtrasSatisfyNonEmpty(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		Locked:     true,
		ExtraRules: []*ateapipb.EgressRule{extraRule(true, "only.internal.example")},
	})
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "only.internal.example", rules[0].GetHttps().GetHostnames()[0])
}

// An agent credential replaces the profile's rule for its host; the Multica
// host's task token is never replaced.
func TestDeriveRulesAgentCredentialOverridesProfile(t *testing.T) {
	ref := egress.SecretRef{Namespace: "creds", Secret: "s", Key: "k"}
	agentRef := egress.SecretRef{Namespace: "creds", Secret: "agent", Key: "token"}
	rules, err := deriveRules(RulesInput{
		Locked:              true,
		GitHosts:            []string{"github.com"},
		MCPServerURLs:       []string{"https://mcp.example.com:8443/v1"},
		EndpointCredentials: endpointCreds("api.openai.com", ref),
		GitCredentials:      gitCreds(map[string]egress.SecretRef{"github.com": ref}),
		AgentCredentials: map[string]egress.Credential{
			"api.openai.com":  bearer(agentRef),
			"github.com":      bearer(agentRef),
			"mcp.example.com": bearer(agentRef),
		},
	})
	require.NoError(t, err)
	require.Len(t, rules, 3)
	for _, host := range []string{"api.openai.com", "github.com", "mcp.example.com"} {
		_, header, prefix, uri := ruleFields(ruleFor(t, rules, host))
		require.Equal(t, "Authorization", header, host)
		require.Equal(t, "Bearer ", prefix, host)
		require.Equal(t, agentRef.URI(), uri, host)
	}
	require.Equal(t, []int32{443, 8443}, ruleFor(t, rules, "mcp.example.com").GetHttps().GetPorts().GetNumbers())

	_, err = deriveRules(RulesInput{
		Locked:           true,
		MulticaHost:      "multica.example.com",
		TaskToken:        ref,
		AgentCredentials: map[string]egress.Credential{"multica.example.com": bearer(agentRef)},
	})
	require.ErrorContains(t, err, `host "multica.example.com" gets two credential rules`)
}

// An MCP server on a non-default port is reachable on that port; a host also
// reached on 443 keeps it.
func TestDeriveRulesMCPServerPort(t *testing.T) {
	rules, err := deriveRules(RulesInput{
		Locked: true,
		MCPServerURLs: []string{
			"https://mcp.example.com:8443/v1",
			"https://both.example.com:8443/v1",
			"https://both.example.com/v1",
			"https://plain.example.com/v1",
		},
	})
	require.NoError(t, err)
	require.Equal(t, []int32{8443}, ruleFor(t, rules, "mcp.example.com").GetHttps().GetPorts().GetNumbers())
	require.Equal(t, []int32{443, 8443}, ruleFor(t, rules, "both.example.com").GetHttps().GetPorts().GetNumbers())
	require.Nil(t, ruleFor(t, rules, "plain.example.com").GetHttps().GetPorts())
}

// An agent's credential replaces the endpoint rule for its host, and
// mcp_share_model_host MCP traffic rides the endpoint rule.
func TestDeriveRulesEndpoints(t *testing.T) {
	ref := func(s string) egress.SecretRef { return egress.SecretRef{Namespace: "c", Secret: s, Key: "api-key"} }
	in := RulesInput{
		Locked: true,
		EndpointCredentials: map[string]egress.Credential{
			"openrouter.ai":                     {Header: "Authorization", Prefix: "Bearer ", Secret: ref("or")},
			"api.anthropic.com":                 {Header: "x-api-key", Secret: ref("anthropic")},
			"generativelanguage.googleapis.com": {Header: "x-goog-api-key", Secret: ref("google")},
		},
	}
	rules, err := deriveRules(in)
	require.NoError(t, err)
	var got [][4]string
	for _, r := range rules {
		host, header, prefix, uri := ruleFields(r)
		got = append(got, [4]string{host, header, prefix, uri})
	}
	require.Equal(t, [][4]string{
		{"api.anthropic.com", "x-api-key", "", ref("anthropic").URI()},
		{"generativelanguage.googleapis.com", "x-goog-api-key", "", ref("google").URI()},
		{"openrouter.ai", "Authorization", "Bearer ", ref("or").URI()},
	}, got)

	agentRef := egress.SecretRef{Namespace: "c", Secret: "agent", Key: "token"}
	in.AgentCredentials = map[string]egress.Credential{"openrouter.ai": bearer(agentRef)}
	rules, err = deriveRules(in)
	require.NoError(t, err)
	require.Len(t, rules, 3)
	_, _, _, uri := ruleFields(ruleFor(t, rules, "openrouter.ai"))
	require.Equal(t, agentRef.URI(), uri, "the agent credential replaces the endpoint rule")

	in.AgentCredentials = nil
	in.MCPShareModelHost = true
	in.MCPServerURLs = []string{"https://openrouter.ai/mcp", "https://api.anthropic.com/mcp", "https://mcp.example.com/mcp"}
	rules, err = deriveRules(in)
	require.NoError(t, err)
	require.Len(t, rules, 4, "three endpoint rules and the other MCP host")
	uniqueHosts(t, rules)
	_, _, _, uri = ruleFields(ruleFor(t, rules, "api.anthropic.com"))
	require.Equal(t, ref("anthropic").URI(), uri)
}

// CheckHosts rejects, with every credential present, what DeriveRules
// derives anyway: a pass-through rule beside another rule for its host, two
// extra rules on one host, and an mcp_auth credential no rule carries.
func TestCheckHosts(t *testing.T) {
	ref := egress.SecretRef{Namespace: "c", Secret: "s", Key: "k"}
	base := func() RulesInput {
		return RulesInput{Locked: true, EndpointCredentials: endpointCreds("gw.example.com", ref)}
	}
	require.NoError(t, CheckHosts(base()))

	for name, tc := range map[string]struct {
		mutate        func(*RulesInput)
		first, second Source
	}{
		"mcp pass-through on endpoint host": {func(in *RulesInput) { in.MCPHosts = []string{"gw.example.com"} }, SourceEndpoint, SourceMCP},
		"git and endpoint": {func(in *RulesInput) {
			in.GitHosts = []string{"gw.example.com"}
			in.GitCredentials = gitCreds(map[string]egress.SecretRef{"gw.example.com": ref})
		}, SourceGit, SourceEndpoint},
		"mcp_auth without a rule": {func(in *RulesInput) {
			in.MCPCredentials = map[string]egress.Credential{"gw.example.com": bearer(ref)}
		}, SourceEndpoint, SourceMCPAuth},
		"extra rules sharing a host": {func(in *RulesInput) {
			in.ExtraRules = []*ateapipb.EgressRule{extraRule(true, "a.example.com"), extraRule(false, "a.example.com")}
		}, SourceExtra, SourceExtra},
		"extra rule on mcp_auth host": {func(in *RulesInput) {
			in.MCPCredentials = map[string]egress.Credential{"m.example.com": bearer(ref)}
			in.ExtraRules = []*ateapipb.EgressRule{extraRule(true, "m.example.com")}
		}, SourceMCPAuth, SourceExtra},
	} {
		in := base()
		tc.mutate(&in)
		var conflict *HostConflict
		require.ErrorAs(t, CheckHosts(in), &conflict, name)
		require.Equal(t, [2]Source{tc.first, tc.second}, [2]Source{conflict.First, conflict.Second}, name)
	}

	// mcp_share_model_host lets an MCP host ride the endpoint rule.
	in := base()
	in.MCPHosts, in.MCPShareModelHost = []string{"gw.example.com"}, true
	in.MCPCredentials = map[string]egress.Credential{"gw.example.com": bearer(ref)}
	require.NoError(t, CheckHosts(in))
}

func TestOwners(t *testing.T) {
	ref := egress.SecretRef{Namespace: "c", Secret: "s", Key: "k"}
	in := RulesInput{
		Locked:              true,
		EndpointCredentials: endpointCreds("gw.example.com", ref),
		MCPHosts:            []string{"gw.example.com", "auth.example.com", "open.example.com"},
		MCPCredentials:      map[string]egress.Credential{"auth.example.com": bearer(ref)},
		MCPShareModelHost:   true,
		ExtraRules:          []*ateapipb.EgressRule{extraRule(false, "db.example.com")},
	}
	d, err := Derive(in)
	require.NoError(t, err)
	require.Equal(t, map[string]Source{
		"gw.example.com":   SourceEndpoint,
		"auth.example.com": SourceMCPAuth,
		"open.example.com": SourceMCP,
		"db.example.com":   SourceExtra,
	}, d.Owners)
	require.Equal(t, bearer(ref), d.Credentials["auth.example.com"])

	// An agent credential takes over an mcp_auth host.
	agent := egress.Credential{Header: "X-Key", Secret: egress.SecretRef{Namespace: "c", Secret: "agent", Key: "k"}}
	in.AgentCredentials = map[string]egress.Credential{"auth.example.com": agent}
	d, err = Derive(in)
	require.NoError(t, err)
	require.Equal(t, SourceAgent, d.Owners["auth.example.com"])
	require.Equal(t, agent, d.Credentials["auth.example.com"])
}

// GitAuth lists the git hosts whose rule injects a credential, whichever
// source it comes from.
func TestDeriveGitAuth(t *testing.T) {
	ref := egress.SecretRef{Namespace: "c", Secret: "s", Key: "k"}
	d, err := Derive(RulesInput{
		Locked:           true,
		GitHosts:         []string{"github.com", "gitlab.com", "git.example.com"},
		GitCredentials:   gitCreds(map[string]egress.SecretRef{"github.com": ref}),
		AgentCredentials: map[string]egress.Credential{"git.example.com": {Header: "X-Token", Secret: ref}},
	})
	require.NoError(t, err)
	require.Equal(t, []GitAuth{{Host: "github.com", Header: "Authorization"}, {Host: "git.example.com", Header: "X-Token"}}, d.GitAuth)
}
