// Package gateway derives the egress rules of a task's AX Gateway from its
// profile, the Multica server and the credentials it may inject.
package gateway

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

	"github.com/fayusohenson/multica-ax/internal/egress"
)

// RulesInput is pure data. Credentials are keyed by normalized host and carry
// their header and prefix with defaults applied.
type RulesInput struct {
	GitHosts []string
	// A git host without a credential derives a pass-through rule so public
	// clones still work.
	GitCredentials map[string]egress.Credential

	EndpointCredentials map[string]egress.Credential

	MulticaHost string
	// MulticaPort 0 means 443.
	MulticaPort int32
	TaskToken   egress.SecretRef

	// AgentCredentials replace the profile's git, endpoint or MCP rule for
	// their host; empty for a profile-scoped Gateway.
	AgentCredentials map[string]egress.Credential

	// MCPServerURLs are in server name order.
	MCPServerURLs     []string
	MCPHosts          []string
	MCPCredentials    map[string]egress.Credential
	MCPShareModelHost bool

	Locked       bool
	AllowedHosts []string
	BlockedHosts []string

	ExtraRules []*ateapipb.EgressRule
}

// Source is the profile declaration a host's egress rule comes from.
type Source string

// Rule sources, in derivation order.
const (
	SourceGit      Source = "git_hosts"
	SourceEndpoint Source = "a model endpoint"
	SourceMultica  Source = "the Multica server"
	SourceAgent    Source = "an agent credential"
	SourceMCPAuth  Source = "mcp_auth"
	SourceMCP      Source = "mcp_servers or mcp_hosts"
	SourcePreset   Source = "the network preset or allowed_hosts"
	SourceExtra    Source = "extra_gateway_rules"
)

// HostConflict is two sources claiming one host, which the gateway rejects.
type HostConflict struct {
	Host          string
	First, Second Source
	Credential    bool
}

func (e *HostConflict) Error() string {
	switch {
	case e.Second == SourceExtra && e.Credential:
		return fmt.Sprintf("gateway: extra gateway rule for host %q: the host already carries a credential-bearing rule (%s); extra rules extend the rule set but never override a credential", e.Host, e.First)
	case e.Credential:
		return fmt.Sprintf("gateway: host %q gets two credential rules (%s and %s); the gateway rejects two rules sharing a hostname", e.Host, e.First, e.Second)
	}
	return fmt.Sprintf("gateway: host %q gets two rules (%s and %s); the gateway rejects two rules sharing a hostname", e.Host, e.First, e.Second)
}

// Derived is a Gateway's rules plus what the run's agent config needs to know
// about them.
type Derived struct {
	Rules  []*ateapipb.EgressRule
	Owners map[string]Source
	// Credentials excludes extra rules.
	Credentials map[string]egress.Credential
	GitAuth     []GitAuth
}

// GitAuth is a credentialed git host and the header its rule replaces.
type GitAuth struct {
	Host, Header string
}

// Derive derives a Gateway's https egress rules. The gateway rejects two rules
// sharing a hostname, so each host gets exactly one rule and the preset only
// fills gaps. Extra rules may replace a pass-through rule but never a
// credential-bearing one. An empty rule set is an error: deny-all means no
// Gateway at all.
func Derive(in RulesInput) (Derived, error) {
	d := derive(in)
	if d.err != nil {
		return Derived{}, d.err
	}
	if len(d.rules) == 0 {
		return Derived{}, errors.New("gateway: profile derives no egress rules; deny-all is the absence of a Gateway, so no Gateway may be created for it")
	}
	out := Derived{Rules: d.rules, Owners: d.owners, Credentials: d.creds}
	for _, rule := range d.rules {
		hosts := rule.GetHttps().GetHostnames()
		headers := rule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(hosts) == 1 && len(headers) > 0 && slices.Contains(in.GitHosts, hosts[0]) {
			out.GitAuth = append(out.GitAuth, GitAuth{Host: hosts[0], Header: headers[0].GetHeader()})
		}
	}
	return out, nil
}

// CheckHosts returns the first *HostConflict in in. It is stricter than
// Derive, which derives whatever the gateway accepts. Pass every credential
// the profile may inject, so each git host counts as credentialed.
func CheckHosts(in RulesInput) error {
	d := derive(in)
	if d.hostErr != nil {
		return d.hostErr
	}
	return d.conflict
}

type derivation struct {
	rules  []*ateapipb.EgressRule
	owners map[string]Source
	creds  map[string]egress.Credential
	// claimed holds the mcp_auth hosts no rule is derived for.
	credentialed map[string]bool
	claimed      map[string]bool
	// conflict is the first conflict only CheckHosts rejects.
	err, hostErr, conflict error
}

func (d *derivation) fail(err error) {
	d.err = cmp.Or(d.err, err)
	if _, ok := errors.AsType[*HostConflict](err); ok {
		d.hostErr = cmp.Or(d.hostErr, err)
	}
}

func (d *derivation) passThrough(host string, src Source) {
	h := egress.NormalizeHost(host)
	if prev, ok := d.owners[h]; ok {
		d.conflict = cmp.Or[error](d.conflict, &HostConflict{Host: h, First: prev, Second: src, Credential: d.credentialed[h]})
	}
	d.rules = append(d.rules, passThroughRule(host))
	d.owners[h] = src
}

func (d *derivation) credential(host string, src Source, cred egress.Credential) {
	h := egress.NormalizeHost(host)
	if cred.Secret == (egress.SecretRef{}) {
		d.fail(fmt.Errorf("gateway: credential rule for host %q has no Secret reference", host))
	}
	if prev, ok := d.owners[h]; ok {
		conflict := &HostConflict{Host: h, First: prev, Second: src, Credential: d.credentialed[h]}
		if conflict.Credential {
			d.fail(conflict)
		} else {
			d.conflict = cmp.Or[error](d.conflict, conflict)
		}
	}
	d.rules = append(d.rules, credentialRule(host, cred))
	d.owners[h] = src
	d.credentialed[h] = true
	d.creds[h] = cred
}

func derive(in RulesInput) *derivation {
	d := &derivation{owners: map[string]Source{}, creds: map[string]egress.Credential{}, credentialed: map[string]bool{}, claimed: map[string]bool{}}
	agentOwned := func(host string) bool {
		_, ok := in.AgentCredentials[egress.NormalizeHost(host)]
		return ok
	}

	for _, host := range in.GitHosts {
		if agentOwned(host) {
			continue
		}
		if cred, ok := in.GitCredentials[host]; ok && cred.Secret != (egress.SecretRef{}) {
			d.credential(host, SourceGit, cred)
		} else {
			d.passThrough(host, SourceGit)
		}
	}

	endpointHosts := map[string]bool{}
	for _, host := range slices.Sorted(maps.Keys(in.EndpointCredentials)) {
		endpointHosts[egress.NormalizeHost(host)] = true
		if agentOwned(host) {
			continue
		}
		d.credential(host, SourceEndpoint, in.EndpointCredentials[host])
	}

	if in.MulticaHost != "" {
		d.credential(in.MulticaHost, SourceMultica, egress.Credential{Header: "Authorization", Prefix: "Bearer ", Secret: in.TaskToken})
		if in.MulticaPort != 0 {
			d.rules[len(d.rules)-1].GetHttps().Ports = &ateapipb.Ports{Numbers: []int32{in.MulticaPort}}
		}
	}

	agentRules := map[string]*ateapipb.EgressRule{}
	for _, host := range slices.Sorted(maps.Keys(in.AgentCredentials)) {
		d.credential(host, SourceAgent, in.AgentCredentials[host])
		agentRules[egress.NormalizeHost(host)] = d.rules[len(d.rules)-1]
	}

	// Declaring an MCP server implicitly allowlists its host on its URL's
	// port; an mcp_hosts entry allows 443.
	// shortcut: agent-supplied MCP servers on another port stay blocked; derive their ports from the claim if one needs it.
	mcpPorts := map[string][]int32{}
	for _, host := range in.MCPHosts {
		mcpPorts[egress.NormalizeHost(host)] = []int32{443}
	}
	var mcpHosts []string
	for _, raw := range in.MCPServerURLs {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil {
			continue
		}
		host, port := egress.NormalizeHost(u.Hostname()), int32(443)
		if n, err := strconv.ParseInt(u.Port(), 10, 32); err == nil {
			port = int32(n)
		}
		if !slices.Contains(mcpPorts[host], port) {
			mcpPorts[host] = append(mcpPorts[host], port)
		}
		mcpHosts = append(mcpHosts, host)
	}
	// With mcp_share_model_host an endpoint rule already covers the MCP host.
	mcpSeen := map[string]bool{}
	for _, host := range slices.Concat(mcpHosts, in.MCPHosts) {
		host = egress.NormalizeHost(host)
		if host == "" || mcpSeen[host] {
			continue
		}
		mcpSeen[host] = true
		if in.MCPShareModelHost && endpointHosts[host] {
			continue
		}
		rule, owned := agentRules[host]
		if owned && !slices.Contains(mcpPorts[host], 443) {
			// The agent's credential serves more than the MCP server.
			mcpPorts[host] = append(mcpPorts[host], 443)
		}
		if !owned {
			if cred, ok := in.MCPCredentials[host]; ok {
				d.credential(host, SourceMCPAuth, cred)
			} else {
				d.passThrough(host, SourceMCP)
			}
			rule = d.rules[len(d.rules)-1]
		}
		if ports := mcpPorts[host]; !slices.Equal(ports, []int32{443}) {
			slices.Sort(ports)
			rule.GetHttps().Ports = &ateapipb.Ports{Numbers: ports}
		}
	}
	// An mcp_auth host no MCP server or mcp_hosts entry names derives no
	// rule, yet its credential still claims the host.
	for _, host := range slices.Sorted(maps.Keys(in.MCPCredentials)) {
		h := egress.NormalizeHost(host)
		if mcpSeen[h] || agentOwned(h) || (in.MCPShareModelHost && endpointHosts[h]) {
			continue
		}
		if prev, ok := d.owners[h]; ok {
			d.conflict = cmp.Or[error](d.conflict, &HostConflict{Host: h, First: prev, Second: SourceMCPAuth, Credential: true})
		}
		d.claimed[h] = true
	}

	if !in.Locked {
		blocked := map[string]bool{}
		for _, h := range in.BlockedHosts {
			blocked[egress.NormalizeHost(h)] = true
		}
		hosts := slices.Concat(developerPresetHosts(), in.AllowedHosts)
		slices.Sort(hosts)
		for _, host := range hosts {
			host = egress.NormalizeHost(host)
			if host == "" || blocked[host] || d.owners[host] != "" {
				continue
			}
			d.passThrough(host, SourcePreset)
		}
	}

	d.mergeExtraRules(in.ExtraRules)
	return d
}

func (d *derivation) mergeExtraRules(extras []*ateapipb.EgressRule) {
	type fragment struct {
		rule  *ateapipb.EgressRule
		first string
		form  string
	}
	frags := make([]fragment, 0, len(extras))
	named := map[string]int{}
	for i, rule := range extras {
		first := ""
		hosts := egress.RuleHostnames(rule)
		if len(hosts) > 0 {
			first = egress.NormalizeHost(hosts[0])
		}
		for _, h := range hosts {
			host := egress.NormalizeHost(h)
			if d.credentialed[host] {
				d.fail(&HostConflict{Host: host, First: d.owners[host], Second: SourceExtra, Credential: true})
				return
			}
			if d.claimed[host] {
				d.conflict = cmp.Or[error](d.conflict, &HostConflict{Host: host, First: SourceMCPAuth, Second: SourceExtra, Credential: true})
			}
			if j, ok := named[host]; ok && j != i {
				d.conflict = cmp.Or[error](d.conflict, &HostConflict{Host: host, First: SourceExtra, Second: SourceExtra})
			}
			named[host] = i
		}
		form, err := protojson.Marshal(rule)
		if err != nil {
			d.fail(fmt.Errorf("gateway: extra_gateway_rules[%d]: serialize rule: %w", i, err))
			return
		}
		frags = append(frags, fragment{rule: rule, first: first, form: string(form)})
	}
	slices.SortFunc(frags, func(a, b fragment) int {
		return cmp.Or(cmp.Compare(a.first, b.first), cmp.Compare(a.form, b.form))
	})

	d.rules = slices.DeleteFunc(d.rules, func(rule *ateapipb.EgressRule) bool {
		return isPassThroughRule(rule) && slices.ContainsFunc(egress.RuleHostnames(rule), func(h string) bool {
			_, ok := named[egress.NormalizeHost(h)]
			return ok
		})
	})
	for _, frag := range frags {
		d.rules = append(d.rules, frag.rule)
	}
	for host := range named {
		d.owners[host] = SourceExtra
	}
}

func isPassThroughRule(rule *ateapipb.EgressRule) bool {
	return len(rule.GetHttps().GetEffects().GetReplaceHeaders()) == 0 &&
		len(rule.GetHttp().GetEffects().GetReplaceHeaders()) == 0
}

// PresetService names a developer network preset service.
type PresetService string

// The preset services the task prompt reports as reachable.
const (
	PresetNPM      PresetService = "npm"
	PresetPyPI     PresetService = "PyPI"
	PresetGoProxy  PresetService = "Go proxy"
	PresetCrates   PresetService = "crates.io"
	PresetRubyGems PresetService = "RubyGems"
	PresetDebian   PresetService = "Debian"
	PresetGitHub   PresetService = "GitHub"
)

type presetService struct {
	Name  PresetService
	Hosts []string
}

// developerPreset is what the "developer" network profile allows without
// credentials.
var developerPreset = []presetService{
	{PresetNPM, []string{"registry.npmjs.org", "registry.yarnpkg.com"}},
	{PresetPyPI, []string{"pypi.org", "files.pythonhosted.org"}},
	{PresetGoProxy, []string{"proxy.golang.org", "sum.golang.org"}},
	{PresetCrates, []string{"crates.io", "index.crates.io", "static.crates.io"}},
	{PresetRubyGems, []string{"rubygems.org"}},
	{PresetDebian, []string{"deb.debian.org", "security.debian.org"}},
	// github.com and api.github.com come from git_hosts.
	{PresetGitHub, []string{"raw.githubusercontent.com", "objects.githubusercontent.com", "release-assets.githubusercontent.com", "codeload.github.com"}},
	{"mise", []string{"mise-versions.jdx.dev", "mise.jdx.dev"}},
	{"Node.js", []string{"nodejs.org"}},
	{"Google downloads", []string{"dl.google.com"}},
	{"Sigstore", []string{"fulcio.sigstore.dev", "rekor.sigstore.dev", "tuf-repo-cdn.sigstore.dev"}},
}

// PresetReachable reports whether blocked leaves every host of name.
func PresetReachable(name PresetService, blocked []string) bool {
	for _, svc := range developerPreset {
		if svc.Name == name {
			return !slices.ContainsFunc(svc.Hosts, func(h string) bool {
				return slices.ContainsFunc(blocked, func(b string) bool { return egress.NormalizeHost(b) == h })
			})
		}
	}
	return false
}

func developerPresetHosts() []string {
	var hosts []string
	for _, svc := range developerPreset {
		hosts = append(hosts, svc.Hosts...)
	}
	return hosts
}

// credentialRule is https because AX rejects header replacement on plain
// http rules.
func credentialRule(hostname string, cred egress.Credential) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{
		Https: &ateapipb.HttpsRule{
			Hostnames: []string{hostname},
			Effects: &ateapipb.HttpRuleEffects{
				ReplaceHeaders: []*ateapipb.CredentialHeader{{
					Header:        cred.Header,
					Prefix:        cred.Prefix,
					CredentialUri: cred.Secret.URI(),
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
