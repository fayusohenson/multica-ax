package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/gateway"
)

// GatewayInput has every credential profile may inject. The caller adds the
// task token and agent credentials, and drops unusable git credentials.
func (c Config) GatewayInput(profile string) gateway.RulesInput {
	return c.gatewayInput(profile, c.Profiles[profile])
}

func (c Config) gatewayInput(name string, p Profile) gateway.RulesInput {
	multicaHost, _ := MulticaEgressHost(c.Multica.ServerURL)
	in := gateway.RulesInput{
		GitHosts:            p.GitHosts,
		GitCredentials:      map[string]egress.Credential{},
		EndpointCredentials: map[string]egress.Credential{},
		MulticaHost:         multicaHost,
		MulticaPort:         MulticaEgressPort(c.Multica.ServerURL),
		AgentCredentials:    map[string]egress.Credential{},
		MCPHosts:            p.MCPHosts,
		MCPCredentials:      map[string]egress.Credential{},
		MCPShareModelHost:   p.MCPShareModelHost,
		Locked:              p.NetworkProfile == NetworkProfileLocked,
		AllowedHosts:        p.AllowedHosts,
		BlockedHosts:        p.BlockedHosts,
		ExtraRules:          p.ExtraRules,
	}
	for _, server := range slices.Sorted(maps.Keys(p.MCPServers)) {
		in.MCPServerURLs = append(in.MCPServerURLs, p.MCPServers[server].URL)
	}
	for _, s := range c.profileSecrets(name, p) {
		switch s.Kind {
		case CredentialEndpoint:
			in.EndpointCredentials[s.Hosts[0]] = s.Credential
		case CredentialGit:
			in.GitCredentials[s.Source] = s.Credential
		case CredentialMCP:
			in.MCPCredentials[s.Source] = s.Credential
		}
	}
	return in
}

// checkProfileHosts checks the profile alone and with each agent binding's
// credentials, as a claim would derive them with every credential present.
func (c *Config) checkProfileHosts(name string, p Profile) error {
	in := c.gatewayInput(name, p)
	if err := gateway.CheckHosts(in); err != nil {
		return c.hostError(fmt.Sprintf("provider_profiles: profile %q", name), name, p, err)
	}
	for _, agentID := range slices.Sorted(maps.Keys(c.Bindings)) {
		in.AgentCredentials = map[string]egress.Credential{}
		for _, s := range BindingSecrets(c.Credentials.Namespace, agentID, c.Bindings[agentID]) {
			in.AgentCredentials[s.Source] = s.Credential
		}
		if err := gateway.CheckHosts(in); err != nil {
			return c.hostError(fmt.Sprintf("agent_bindings: agent %q", agentID), name, p, err)
		}
	}
	return nil
}

func (c *Config) hostError(subject, profile string, p Profile, err error) error {
	var hc *gateway.HostConflict
	if !errors.As(err, &hc) {
		return fmt.Errorf("%s: %w", subject, err)
	}
	describe := func(s gateway.Source) string {
		switch s {
		case gateway.SourceEndpoint:
			return fmt.Sprintf("model endpoint %q", c.profileEndpointHosts(p)[hc.Host])
		case gateway.SourceMultica:
			return "the Multica server host"
		}
		return string(s)
	}
	var extras []int
	for i, rule := range p.ExtraRules {
		if slices.ContainsFunc(egress.RuleHostnames(rule), func(h string) bool { return egress.NormalizeHost(h) == hc.Host }) {
			extras = append(extras, i)
		}
	}
	switch {
	case hc.First == gateway.SourceAgent && hc.Second == gateway.SourceExtra:
		return fmt.Errorf("%s credential host %q is selected by profile %q extra_gateway_rules[%d]; extra rules extend the rule set but never override a credential",
			subject, hc.Host, profile, extras[0])
	case hc.First == gateway.SourceMultica && hc.Second == gateway.SourceAgent:
		return fmt.Errorf("%s credential host %q is the Multica server host, which carries the task token", subject, hc.Host)
	case hc.First == gateway.SourceExtra && len(extras) > 1:
		return fmt.Errorf("%s extra_gateway_rules[%d] and [%d] both name host %q; the gateway rejects two rules sharing a hostname, so merge them",
			subject, extras[0], extras[1], hc.Host)
	case hc.Second == gateway.SourceExtra:
		return fmt.Errorf("%s extra_gateway_rules[%d] collides with host %q, which carries a credential-bearing egress rule (%s); extra rules extend the rule set but never override a credential",
			subject, extras[0], hc.Host, describe(hc.First))
	}
	hint := ""
	if hc.First == gateway.SourceMCP || hc.Second == gateway.SourceMCP {
		hint = " — cover the host with mcp_auth, or set mcp_share_model_host for a model endpoint's host"
	}
	return fmt.Errorf("%s egress rule for host %q is declared twice (%s and %s); the gateway rejects two rules sharing a hostname%s",
		subject, hc.Host, describe(hc.First), describe(hc.Second), hint)
}

func (c *Config) profileEndpointHosts(p Profile) map[string]string {
	hosts := map[string]string{}
	for _, name := range p.ModelEndpoints {
		if e, ok := c.Endpoints[name]; ok {
			if _, seen := hosts[e.Host()]; !seen {
				hosts[e.Host()] = name
			}
		}
	}
	return hosts
}

func parseExtraRules(profile string, raws []json.RawMessage) ([]*ateapipb.EgressRule, error) {
	if len(raws) == 0 {
		return nil, nil
	}
	rules := make([]*ateapipb.EgressRule, len(raws))
	for i, raw := range raws {
		rule, err := egress.ParseRule(raw)
		if err != nil {
			return nil, fmt.Errorf("provider_profiles: profile %q extra_gateway_rules[%d] is not a valid ateapi.v1.EgressRule: %w", profile, i, err)
		}
		if err := egress.ValidateRule(fmt.Sprintf("extra_gateway_rules[%d]", i), rule); err != nil {
			return nil, fmt.Errorf("provider_profiles: profile %q %w", profile, err)
		}
		rules[i] = rule
	}
	return rules, nil
}

// checkExtraRuleCredentials confines extra-rule Secrets to the credential
// namespace; the gateway would inject any Secret the atespace may read.
func checkExtraRuleCredentials(profile string, rules []*ateapipb.EgressRule, namespace string) error {
	for i, rule := range rules {
		for _, uri := range egress.RuleCredentialURIs(rule) {
			ref, err := egress.ParseSecretURI(uri)
			if err != nil {
				return fmt.Errorf("provider_profiles: profile %q extra_gateway_rules[%d]: %w", profile, i, err)
			}
			if ref.Namespace != namespace {
				return fmt.Errorf("provider_profiles: profile %q extra_gateway_rules[%d]: credential URI %q names namespace %q; extra rules may only inject Secrets of the credential namespace %q",
					profile, i, uri, ref.Namespace, namespace)
			}
		}
	}
	return nil
}
