package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// credentialedRuleSources returns the hosts that get a derived credentialed
// egress rule for the profile, each mapped to its source for error messages.
// At most one credentialed source may claim a host within one gateway: the
// profile's sources and one bound agent's credentials, since a gateway
// carries only its own agent's.
func (c *Config) credentialedRuleSources(profile string, p Profile) (map[string]string, error) {
	sources := map[string]string{}
	take := func(claimed map[string]string, host, what string) error {
		if host == "" {
			return nil
		}
		if prev, ok := claimed[host]; ok {
			return fmt.Errorf("provider_profiles: profile %q egress rule for host %q is declared twice (%s and %s); the gateway rejects two rules sharing a hostname",
				profile, host, prev, what)
		}
		claimed[host] = what
		return nil
	}
	for _, host := range p.GitHosts {
		if err := take(sources, host, "git_hosts"); err != nil {
			return nil, err
		}
	}
	if err := take(sources, p.ModelHost(), "model_provider"); err != nil {
		return nil, err
	}
	multicaHost, _ := MulticaEgressHost(c.Multica.ServerURL)
	if err := take(sources, multicaHost, "the Multica server host"); err != nil {
		return nil, err
	}
	for host := range p.MCPAuth {
		if p.MCPShareModelHost && host == p.ModelHost() {
			continue // covered by the model rule
		}
		if err := take(sources, host, "mcp_auth"); err != nil {
			return nil, err
		}
	}
	profileSources := maps.Clone(sources)
	for _, agentID := range slices.Sorted(maps.Keys(c.Bindings)) {
		b := c.Bindings[agentID]
		if b.Profile != profile {
			continue
		}
		gateway := maps.Clone(profileSources)
		for _, cred := range b.Credentials {
			host, what := NormalizeHost(cred.Host), fmt.Sprintf("agent_bindings credentials (agent %q)", agentID)
			if err := take(gateway, host, what); err != nil {
				return nil, err
			}
			if _, ok := sources[host]; !ok {
				sources[host] = what
			}
		}
	}
	return sources, nil
}

// extraGatewayRules parses a profile's extra_gateway_rules strictly with
// protojson, validates each rule, and rejects any rule selecting a host in
// credentialed: extra rules extend the rule set but never override a
// credential.
func extraGatewayRules(profile string, raws []json.RawMessage, credentialed map[string]string) ([]*ateapipb.EgressRule, error) {
	if len(raws) == 0 {
		return nil, nil
	}
	rules := make([]*ateapipb.EgressRule, len(raws))
	for i, raw := range raws {
		rule := &ateapipb.EgressRule{}
		if err := protojson.Unmarshal(raw, rule); err != nil {
			return nil, fmt.Errorf("provider_profiles: profile %q extra_gateway_rules[%d] is not a valid ateapi.v1.EgressRule: %w", profile, i, err)
		}
		if err := ValidateEgressRule(fmt.Sprintf("extra_gateway_rules[%d]", i), rule); err != nil {
			return nil, fmt.Errorf("provider_profiles: profile %q %w", profile, err)
		}
		rules[i] = rule
	}
	for i, rule := range rules {
		for _, h := range EgressRuleHostnames(rule) {
			host := NormalizeHost(h)
			if source, ok := credentialed[host]; ok {
				return nil, fmt.Errorf(
					"provider_profiles: profile %q extra_gateway_rules[%d] collides with host %q, which carries a credential-bearing egress rule (%s); extra rules extend the rule set but never override a credential",
					profile, i, host, source)
			}
		}
	}
	return rules, nil
}

// ValidateEgressRule reports the first problem that would make rule unusable
// in a gateway, using field to anchor the message. It implements the pinned
// ax-server's per-rule validation (internal/apivalidation.ValidateGateway)
// plus Substrate's hostname wildcard rule.
func ValidateEgressRule(field string, rule *ateapipb.EgressRule) error {
	kind, hostnames, effects, ports := egressRuleFields(rule)
	if kind == "" {
		return fmt.Errorf("%s: exactly one of http, https, or tlsPassthrough is required", field)
	}
	field += "." + kind
	credential := len(effects.GetReplaceHeaders()) > 0
	if credential && kind == "http" {
		return fmt.Errorf("%s.effects.replaceHeaders: not allowed on an http rule: the credential would be sent in cleartext", field)
	}
	for j, name := range hostnames {
		if reason := deniedEgressHostname(name); reason != "" {
			return fmt.Errorf("%s.hostnames[%d]: %q is not allowed: %s", field, j, name, reason)
		}
		if err := checkHostnameWildcard(name); err != nil {
			return fmt.Errorf("%s.hostnames[%d]: %q is not allowed: %w", field, j, name, err)
		}
		if credential && strings.HasPrefix(name, "*.") {
			return fmt.Errorf("%s.effects.replaceHeaders: not allowed with wildcard hostname %q: name each host that gets the credential", field, name)
		}
	}
	// Unlike http and https, passthrough has no default port.
	if kind == "tlsPassthrough" && ports.GetAll() == nil && len(ports.GetNumbers()) == 0 {
		return fmt.Errorf("%s.ports: required, set numbers or all", field)
	}
	return nil
}

// EgressRuleHostnames returns the hostnames a rule selects, or nil when the
// rule does not set exactly one kind.
func EgressRuleHostnames(rule *ateapipb.EgressRule) []string {
	_, hostnames, _, _ := egressRuleFields(rule)
	return hostnames
}

// egressRuleFields returns the manifest name of the single rule kind that is
// set ("" unless exactly one is) and the fields the checks read. Kept
// verbatim with the pinned module's apivalidation.
func egressRuleFields(rule *ateapipb.EgressRule) (kind string, hostnames []string, effects *ateapipb.HttpRuleEffects, ports *ateapipb.Ports) {
	http, https, passthrough := rule.GetHttp(), rule.GetHttps(), rule.GetTlsPassthrough()
	switch {
	case http != nil && https == nil && passthrough == nil:
		return "http", http.GetHostnames(), http.GetEffects(), http.GetPorts()
	case https != nil && http == nil && passthrough == nil:
		return "https", https.GetHostnames(), https.GetEffects(), https.GetPorts()
	case passthrough != nil && http == nil && https == nil:
		return "tlsPassthrough", passthrough.GetHostnames(), nil, passthrough.GetPorts()
	}
	return "", nil, nil, nil
}

// deniedEgressHostname returns why a hostname is not allowed, or "" if it is.
// Kept verbatim with the pinned module's apivalidation.
func deniedEgressHostname(name string) string {
	switch {
	case name == "*":
		return "it matches every host, including hosts inside the cluster"
	case isIPAddress(name):
		return "IP addresses cannot be used, name the host instead"
	case name == "localhost" || strings.HasSuffix(name, ".localhost"):
		return "it would be the egress gateway's localhost; a task reaches its own without a rule"
	}
	return ""
}

// checkHostnameWildcard enforces that '*' appears only as the whole leftmost
// label, as in "*.example.com".
func checkHostnameWildcard(name string) error {
	for i, label := range strings.Split(name, ".") {
		if !strings.Contains(label, "*") {
			continue
		}
		if i == 0 && label == "*" {
			return nil
		}
		return errors.New("a wildcard may only be the whole leftmost label, as in *.example.com")
	}
	return nil
}

// isIPAddress reports whether name is an IP address; as in Agent Substrate, a
// name whose last label is numeric counts as one.
func isIPAddress(name string) bool {
	if _, err := netip.ParseAddr(name); err == nil {
		return true
	}
	last := name[strings.LastIndexByte(name, '.')+1:]
	return last != "" && strings.Trim(last, "0123456789") == ""
}
