package substrate

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

// presetHosts extracts the pass-through (allow-only) hosts from a rule set:
// no header, no credential URI.
func presetHosts(rules []EgressRule) map[string]bool {
	hosts := map[string]bool{}
	for _, r := range rules {
		if r.Header == "" && r.CredentialURI == "" {
			for _, h := range r.Hostnames {
				hosts[h] = true
			}
		}
	}
	return hosts
}

func TestDefaultEgressRules_DeveloperPresetIsDefault(t *testing.T) {
	// An empty NetworkProfile resolves to the developer preset: the resolved
	// default must not depend on the profile having passed config.Load.
	p := config.Profile{GitHosts: []string{}, ModelProvider: "anthropic"}
	rules, warnings := DefaultEgressRules(p, "", nil,
		CredentialRef{Namespace: "c", Secret: "m", Key: "k"}, CredentialRef{}, nil, nil, nil)
	require.Empty(t, warnings)

	pass := presetHosts(rules)
	for _, host := range DeveloperPresetHosts {
		require.True(t, pass[host], "preset host %q must be reachable", host)
	}
	// The credential rules are untouched by the preset.
	var modelRule *EgressRule
	for i := range rules {
		if rules[i].Header == "x-api-key" {
			modelRule = &rules[i]
		}
	}
	require.NotNil(t, modelRule)
	require.Equal(t, "ate-secret://k8s.io/default/c/m/k", modelRule.CredentialURI)

	// Every preset host appears in exactly one rule: the gateway rejects
	// two rules sharing a hostname.
	seen := map[string]int{}
	for _, r := range rules {
		require.Len(t, r.Hostnames, 1)
		seen[r.Hostnames[0]]++
	}
	for host, n := range seen {
		require.Equal(t, 1, n, "host %q must appear in exactly one rule", host)
	}
}

func TestDefaultEgressRules_LockedEmitsNoPreset(t *testing.T) {
	p := config.Profile{
		GitHosts:       []string{"github.com"},
		ModelProvider:  "anthropic",
		NetworkProfile: config.NetworkProfileLocked,
	}
	rules, _ := DefaultEgressRules(p, "multica.example.com",
		map[string]CredentialRef{}, // no usable credential: github.com stays pass-through
		CredentialRef{Namespace: "c", Secret: "m", Key: "k"}, CredentialRef{}, nil, nil, nil)
	require.Len(t, rules, 3, "2 git hosts' worth of rules + model; locked adds nothing")

	for _, r := range rules {
		if r.Header == "" && r.CredentialURI == "" {
			require.Equal(t, []string{"github.com"}, r.Hostnames)
		}
	}
}

func TestDefaultEgressRules_BlockedHostsCarveOutOfPreset(t *testing.T) {
	p := config.Profile{
		GitHosts:       []string{},
		NetworkProfile: config.NetworkProfileDeveloper,
		BlockedHosts:   []string{"crates.io", "  RubyGems.ORG "},
	}
	rules, _ := DefaultEgressRules(p, "", nil, CredentialRef{Namespace: "c", Secret: "m", Key: "k"}, CredentialRef{}, nil, nil, nil)
	pass := presetHosts(rules)
	require.NotContains(t, pass, "crates.io")
	require.NotContains(t, pass, "rubygems.org", "blocked hosts are normalized like the preset")
	require.True(t, pass["pypi.org"], "a block carves out only its own hosts")

	// A blocked host never suppresses a credentialed rule for it.
	p.GitHosts = []string{"crates.io"}
	rules, _ = DefaultEgressRules(p, "", map[string]CredentialRef{"crates.io": {Namespace: "c", Secret: "g", Key: "k"}},
		CredentialRef{Namespace: "c", Secret: "m", Key: "k"}, CredentialRef{}, nil, nil, nil)
	found := false
	for _, r := range rules {
		if r.Hostnames[0] == "crates.io" {
			found = true
			require.NotEmpty(t, r.CredentialURI, "the credential rule survives the block")
		}
	}
	require.True(t, found)
}

func TestDefaultEgressRules_AllowedHostsExtendAndDedupe(t *testing.T) {
	p := config.Profile{
		GitHosts:     []string{},
		AllowedHosts: []string{"api.internal.example.com", "registry.npmjs.org", "api.internal.example.com"},
	}
	rules, _ := DefaultEgressRules(p, "", nil, CredentialRef{Namespace: "c", Secret: "m", Key: "k"}, CredentialRef{}, nil, nil, nil)
	pass := presetHosts(rules)
	require.True(t, pass["api.internal.example.com"])

	// No hostname may appear twice, including a preset host repeated in
	// allowed_hosts.
	seen := map[string]int{}
	for _, r := range rules {
		seen[r.Hostnames[0]]++
	}
	for host, n := range seen {
		require.Equal(t, 1, n, "host %q must appear in exactly one rule", host)
	}
}

func TestDefaultEgressRules_PresetYieldsToCredentialedAndMCPRules(t *testing.T) {
	// The multica host, a git host and an MCP host are all preset-relevant
	// names; the credential/MCP rules win and the preset adds no duplicates.
	p := config.Profile{
		GitHosts:      []string{"codeload.github.com"},
		ModelProvider: "models.example.com",
		MCPHosts:      []string{"pypi.org"},
	}
	rules, warnings := DefaultEgressRules(p, "multica.example.com",
		map[string]CredentialRef{"codeload.github.com": {Namespace: "c", Secret: "g", Key: "k"}},
		CredentialRef{Namespace: "c", Secret: "m", Key: "k"},
		CredentialRef{Namespace: "c", Secret: "t", Key: "k"}, nil, p.MCPHosts, nil)
	require.Empty(t, warnings)

	seen := map[string]int{}
	for _, r := range rules {
		seen[r.Hostnames[0]]++
	}
	for host, n := range seen {
		require.Equal(t, 1, n, "host %q must appear in exactly one rule", host)
	}
}
