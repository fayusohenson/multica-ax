package ax

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/fayusohenson/multica-ax/internal/config"
)

// SecretRef identifies one key of a Kubernetes Secret.
type SecretRef struct {
	Namespace string
	Secret    string
	Key       string
}

func (r SecretRef) uri() string { return CredentialURI(r.Namespace, r.Secret, r.Key) }

// AgentCredential is one agent-scoped credential: the header and prefix as
// declared (config.AuthHeader applies the defaults) and its Secret.
type AgentCredential struct {
	Header string
	Prefix string
	Secret SecretRef
}

// RulesInput is the input to DeriveGatewayRules. It is pure data: derivation
// performs no I/O.
type RulesInput struct {
	Profile config.Profile

	// MulticaHost is the Multica server's hostname; empty derives no rule.
	MulticaHost string
	// MulticaPort is the server's https port; 0 is the default 443.
	MulticaPort int32

	// AgentCredentials maps a normalized host to an agent-scoped credential
	// of the agent the Gateway serves; empty for a profile-scoped Gateway. It
	// replaces the profile's git, model or MCP rule for its host.
	AgentCredentials map[string]AgentCredential

	// GitCredentials maps a Profile.GitHosts entry to its live credential. A
	// git host without one derives a pass-through rule so public clones still
	// work.
	GitCredentials map[string]SecretRef

	ModelCredential     SecretRef
	TaskTokenCredential SecretRef

	// MCPCredentials maps each Profile.MCPAuth host to its Secret.
	MCPCredentials map[string]SecretRef

	// ExtraRules are the profile's validated extra_gateway_rules.
	ExtraRules []*ateapipb.EgressRule
}

// DeriveGatewayRules derives a Gateway's https egress rules, in order: git
// hosts, the model provider, the Multica server, agent-scoped credentials,
// MCP hosts, then the network preset. The gateway rejects two rules sharing a
// hostname, so each host gets exactly one rule and the preset only fills gaps;
// an agent's credential takes the place of the profile's rule for its host.
// Extra rules are merged last; they may replace a pass-through rule but never
// a credential-bearing one. An empty result is an error: deny-all is expressed
// by having no Gateway at all.
func DeriveGatewayRules(in RulesInput) ([]*ateapipb.EgressRule, error) {
	p := in.Profile

	var rules []*ateapipb.EgressRule
	seen := map[string]bool{}
	credentialed := map[string]bool{}
	var credErr error
	addPassThrough := func(host string) {
		rules = append(rules, passThroughRule(host))
		seen[normalizeHost(host)] = true
	}
	agentOwned := func(host string) bool {
		_, ok := in.AgentCredentials[normalizeHost(host)]
		return ok
	}
	addCredential := func(host, header, prefix string, ref SecretRef) {
		if ref == (SecretRef{}) {
			credErr = cmp.Or(credErr, fmt.Errorf("ax: credential rule for host %q has no Secret reference", host))
		}
		if credentialed[normalizeHost(host)] {
			credErr = cmp.Or(credErr, fmt.Errorf("ax: host %q gets two credential rules; the gateway rejects two rules sharing a hostname", host))
		}
		rules = append(rules, credentialRule(host, header, prefix, ref.uri()))
		seen[normalizeHost(host)] = true
		credentialed[normalizeHost(host)] = true
	}

	for _, host := range p.GitHosts {
		if agentOwned(host) {
			continue
		}
		if ref, ok := in.GitCredentials[host]; ok && ref != (SecretRef{}) {
			header, prefix := p.GitAuthHeader(host)
			addCredential(host, header, prefix, ref)
		} else {
			addPassThrough(host)
		}
	}

	if mh := p.ModelHost(); mh != "" && !agentOwned(mh) {
		header, prefix := ModelAuthHeader(p.ModelProvider)
		if h := strings.TrimSpace(p.ModelAuthHeader); h != "" {
			header = h
		}
		if p.ModelAuthPrefix != "" {
			prefix = p.ModelAuthPrefix
		}
		addCredential(mh, header, prefix, in.ModelCredential)
	}

	if in.MulticaHost != "" {
		addCredential(in.MulticaHost, "Authorization", "Bearer ", in.TaskTokenCredential)
		if in.MulticaPort != 0 {
			rules[len(rules)-1].GetHttps().Ports = &ateapipb.Ports{Numbers: []int32{in.MulticaPort}}
		}
	}

	agentRules := map[string]*ateapipb.EgressRule{}
	for _, host := range slices.Sorted(maps.Keys(in.AgentCredentials)) {
		cred := in.AgentCredentials[host]
		header, prefix := config.AuthHeader(cred.Header, cred.Prefix)
		addCredential(host, header, prefix, cred.Secret)
		agentRules[normalizeHost(host)] = rules[len(rules)-1]
	}

	// Declaring an MCP server implicitly allowlists its host on its URL's
	// port; an mcp_hosts entry allows 443.
	// shortcut: agent-supplied MCP servers on another port stay blocked; derive their ports from the claim if one needs it.
	mcpPorts := map[string][]int32{}
	for _, host := range p.MCPHosts {
		mcpPorts[normalizeHost(host)] = []int32{443}
	}
	var mcpHosts []string
	for _, name := range slices.Sorted(maps.Keys(p.MCPServers)) {
		u, err := url.Parse(strings.TrimSpace(p.MCPServers[name].URL))
		if err != nil {
			continue
		}
		host, port := normalizeHost(u.Hostname()), int32(443)
		if n, err := strconv.ParseInt(u.Port(), 10, 32); err == nil {
			port = int32(n)
		}
		if !slices.Contains(mcpPorts[host], port) {
			mcpPorts[host] = append(mcpPorts[host], port)
		}
		mcpHosts = append(mcpHosts, host)
	}
	// With mcp_share_model_host the model rule already covers the MCP host.
	mcpSeen := map[string]bool{}
	for _, host := range slices.Concat(mcpHosts, p.MCPHosts) {
		host = normalizeHost(host)
		if host == "" || mcpSeen[host] {
			continue
		}
		mcpSeen[host] = true
		if p.MCPShareModelHost && host == p.ModelHost() {
			continue
		}
		rule, owned := agentRules[host]
		if owned && !slices.Contains(mcpPorts[host], 443) {
			// The agent's credential serves more than the MCP server.
			mcpPorts[host] = append(mcpPorts[host], 443)
		}
		if !owned {
			if cred, ok := p.MCPAuth[host]; ok {
				header, prefix := cred.AuthHeader()
				addCredential(host, header, prefix, in.MCPCredentials[host])
			} else {
				addPassThrough(host)
			}
			rule = rules[len(rules)-1]
		}
		if ports := mcpPorts[host]; !slices.Equal(ports, []int32{443}) {
			slices.Sort(ports)
			rule.GetHttps().Ports = &ateapipb.Ports{Numbers: ports}
		}
	}

	// "locked" emits no preset; config.Load rejects any other value.
	if profile := strings.ToLower(strings.TrimSpace(p.NetworkProfile)); profile == "" || profile == config.NetworkProfileDeveloper {
		blocked := map[string]bool{}
		for _, h := range p.BlockedHosts {
			blocked[normalizeHost(h)] = true
		}
		hosts := slices.Concat(developerPresetHosts(), p.AllowedHosts)
		slices.Sort(hosts)
		for _, host := range hosts {
			host = normalizeHost(host)
			if host == "" || blocked[host] || seen[host] {
				continue
			}
			addPassThrough(host)
		}
	}

	if credErr != nil {
		return nil, credErr
	}
	rules, err := mergeExtraRules(rules, credentialed, in.ExtraRules)
	if err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, errors.New("ax: profile derives no egress rules; deny-all is the absence of a Gateway, so no Gateway may be created for it")
	}
	return rules, nil
}

// mergeExtraRules appends extras sorted by first hostname, then serialized
// form, so the rule set is deterministic. An extra rule replaces any
// pass-through rule on one of its hosts but must not touch a credentialed
// host. Extras are re-validated in case the input bypassed config.Load.
func mergeExtraRules(rules []*ateapipb.EgressRule, credentialed map[string]bool, extras []*ateapipb.EgressRule) ([]*ateapipb.EgressRule, error) {
	type fragment struct {
		rule  *ateapipb.EgressRule
		first string
		form  string
	}
	frags := make([]fragment, 0, len(extras))
	for i, rule := range extras {
		field := fmt.Sprintf("extra_gateway_rules[%d]", i)
		if err := config.ValidateEgressRule(field, rule); err != nil {
			return nil, fmt.Errorf("ax: %w", err)
		}
		first := ""
		if hosts := config.EgressRuleHostnames(rule); len(hosts) > 0 {
			first = normalizeHost(hosts[0])
		}
		form, err := protojson.Marshal(rule)
		if err != nil {
			return nil, fmt.Errorf("ax: %s: serialize rule: %w", field, err)
		}
		frags = append(frags, fragment{rule: rule, first: first, form: string(form)})
	}
	slices.SortFunc(frags, func(a, b fragment) int {
		return cmp.Or(cmp.Compare(a.first, b.first), cmp.Compare(a.form, b.form))
	})

	for _, frag := range frags {
		hosts := config.EgressRuleHostnames(frag.rule)
		for _, h := range hosts {
			if host := normalizeHost(h); credentialed[host] {
				return nil, fmt.Errorf("ax: extra gateway rule for host %q: host %q already carries a credential-bearing rule; extra rules extend the rule set but never override a credential", frag.first, host)
			}
		}
		rules = slices.DeleteFunc(rules, func(rule *ateapipb.EgressRule) bool {
			return isPassThroughRule(rule) && overlapsHost(rule, hosts)
		})
		rules = append(rules, frag.rule)
	}
	return rules, nil
}

func normalizeHost(host string) string { return strings.ToLower(strings.TrimSpace(host)) }

func isPassThroughRule(rule *ateapipb.EgressRule) bool {
	return len(rule.GetHttps().GetEffects().GetReplaceHeaders()) == 0 &&
		len(rule.GetHttp().GetEffects().GetReplaceHeaders()) == 0
}

func overlapsHost(rule *ateapipb.EgressRule, hosts []string) bool {
	return slices.ContainsFunc(config.EgressRuleHostnames(rule), func(h string) bool {
		return slices.Contains(hosts, normalizeHost(h))
	})
}

// ModelAuthHeader returns the default credential header and value prefix for
// a model provider's family.
func ModelAuthHeader(provider string) (header, prefix string) {
	switch (config.Profile{ModelProvider: provider}).ModelFamily() {
	case "anthropic":
		return "x-api-key", ""
	case "google":
		return "x-goog-api-key", ""
	default:
		return "Authorization", "Bearer "
	}
}

// developerPresetHosts returns the hosts the "developer" network profile
// allows without credentials: package registries, Debian repositories, GitHub
// content hosts, toolchain downloads and Sigstore.
func developerPresetHosts() []string {
	return []string{
		"registry.npmjs.org",
		"registry.yarnpkg.com",
		"pypi.org",
		"files.pythonhosted.org",
		"proxy.golang.org",
		"sum.golang.org",
		"crates.io",
		"index.crates.io",
		"static.crates.io",
		"rubygems.org",
		"deb.debian.org",
		"security.debian.org",
		// github.com and api.github.com come from git_hosts.
		"raw.githubusercontent.com",
		"objects.githubusercontent.com",
		"release-assets.githubusercontent.com",
		"codeload.github.com",
		"mise-versions.jdx.dev",
		"mise.jdx.dev",
		"nodejs.org",
		"dl.google.com",
		"fulcio.sigstore.dev",
		"rekor.sigstore.dev",
		"tuf-repo-cdn.sigstore.dev",
	}
}

// CredentialURI renders the k8s.io credential-provider URI for one Secret key.
// "default" is the provider's local-locator segment, not a namespace.
func CredentialURI(namespace, secret, key string) string {
	return fmt.Sprintf("ate-secret://k8s.io/default/%s/%s/%s", namespace, secret, key)
}

// credentialRule returns an https rule injecting the credential at uri. AX
// rejects header replacement on plain http rules.
func credentialRule(hostname, header, prefix, uri string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{
		Https: &ateapipb.HttpsRule{
			Hostnames: []string{hostname},
			Effects: &ateapipb.HttpRuleEffects{
				ReplaceHeaders: []*ateapipb.CredentialHeader{{
					Header:        header,
					Prefix:        prefix,
					CredentialUri: uri,
				}},
			},
		},
	}
}

func passThroughRule(hostname string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{
		Https: &ateapipb.HttpsRule{Hostnames: []string{hostname}},
	}
}
