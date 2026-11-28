package config

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/identity"
)

// DNS-1123 limits.
const (
	maxSecretName  = 253
	maxSecretLabel = 63
)

// GitCredentialRef names the Secret for a profile's git host:
// multica-<profile>-git-<host>, key "token", holding base64("<user>:<pat>")
// because the rule's prefix is "Basic ".
func GitCredentialRef(namespace, profileName, host string) egress.SecretRef {
	return egress.SecretRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-git-%s", profileName, host)),
		Key:       "token",
	}
}

// EndpointCredentialRef names the Secret holding a model endpoint's raw key.
func EndpointCredentialRef(namespace, endpoint string) egress.SecretRef {
	return egress.SecretRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName("multica-endpoint-" + endpoint),
		Key:       "api-key",
	}
}

// EndpointSecretRef applies auth's overrides to EndpointCredentialRef.
func EndpointSecretRef(namespace, endpoint string, auth EndpointAuth) egress.SecretRef {
	return secretOverride(EndpointCredentialRef(namespace, endpoint), auth.SecretName, auth.SecretKey)
}

// TaskTokenCredentialRef names the per-actor task-token Secret:
// multica-task-token-<actor>, key "token". The bridge rewrites it at run
// boundaries.
func TaskTokenCredentialRef(namespace, actorName string) egress.SecretRef {
	return egress.SecretRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName("multica-task-token-" + actorName),
		Key:       "token",
	}
}

// AgentCredentialRef names the agent-scoped credential Secret for host:
// multica-agent-cred-<agentID>-<host>, key "token".
func AgentCredentialRef(namespace, agentID, host string) egress.SecretRef {
	return egress.SecretRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-agent-cred-%s-%s", agentID, host)),
		Key:       "token",
	}
}

// MCPCredentialRef names the profile's MCP credential Secret for host:
// multica-<profile>-mcp-<host>, key "token".
func MCPCredentialRef(namespace, profileName, host string) egress.SecretRef {
	return egress.SecretRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-mcp-%s", profileName, host)),
		Key:       "token",
	}
}

// SanitizeSecretName maps name to a valid DNS-1123 subdomain. A changed input
// gets a short sha256 suffix so distinct inputs cannot collide.
func SanitizeSecretName(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	var last byte
	for i := range len(name) {
		c := name[i]
		switch {
		case c >= 'A' && c <= 'Z':
			c += 'a' - 'A'
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '.':
		default:
			c = '-'
		}
		// DNS labels must be non-empty.
		if (c == '-' || c == '.') && c == last {
			continue
		}
		last = c
		b.WriteByte(c)
	}

	base := strings.Trim(b.String(), "-.")
	changed := base != name || base == "" || len(base) > maxSecretName
	for label := range strings.SplitSeq(base, ".") {
		if len(label) > maxSecretLabel {
			changed = true
			break
		}
	}

	suffix := ""
	if changed {
		suffix = identity.HashSuffix(name)
	}
	return truncateLabels(identity.ShortName(base, suffix, maxSecretName, "-."), suffix)
}

func truncateLabels(name, suffix string) string {
	labels := strings.Split(name, ".")
	for i, label := range labels {
		if len(label) <= maxSecretLabel {
			continue
		}
		keep := ""
		if i == len(labels)-1 && suffix != "" && strings.HasSuffix(label, suffix) {
			keep = suffix
		}
		prefix := strings.TrimRight(label[:maxSecretLabel-len(keep)], "-")
		if prefix == "" {
			prefix = "x"
		}
		labels[i] = prefix + keep
	}
	return strings.Join(labels, ".")
}

func secretOverride(r egress.SecretRef, secret, key string) egress.SecretRef {
	if secret != "" {
		r.Secret = SanitizeSecretName(secret)
	}
	if key != "" {
		r.Key = key
	}
	return r
}

// CredentialKind is what a credential Secret serves.
type CredentialKind string

// Credential kinds, by the config field that declares them.
const (
	CredentialEndpoint  CredentialKind = "endpoint"
	CredentialGit       CredentialKind = "git"
	CredentialMCP       CredentialKind = "mcp"
	CredentialAgent     CredentialKind = "agent"
	CredentialExtraRule CredentialKind = "extra-rule"
)

// CredentialSecret is an operator-owned Secret the gateway injects for a
// profile or an agent binding; the bridge-written task token is not one.
type CredentialSecret struct {
	Kind CredentialKind
	// Source is the endpoint name of an endpoint credential, else the
	// declaring host. RuleIndex and HeaderIndex locate an extra rule's.
	Source                 string
	RuleIndex, HeaderIndex int
	Hosts                  []string
	egress.Credential
	// Optional marks a git credential: without it the host clones
	// anonymously.
	Optional bool
}

// EndpointSecret is the credential of model endpoint name.
func EndpointSecret(namespace, name string, e ModelEndpoint) CredentialSecret {
	header, prefix := e.AuthHeader()
	return CredentialSecret{
		Kind:       CredentialEndpoint,
		Source:     name,
		Hosts:      []string{e.Host()},
		Credential: egress.Credential{Header: header, Prefix: prefix, Secret: EndpointSecretRef(namespace, name, e.Auth)},
	}
}

// ProfileSecrets lists the credential Secrets profile injects: one per model
// endpoint host (load lets endpoints share a host only with one credential).
func (c Config) ProfileSecrets(profile string) []CredentialSecret {
	return c.profileSecrets(profile, c.Profiles[profile])
}

func (c Config) profileSecrets(profile string, p Profile) []CredentialSecret {
	ns := c.Credentials.Namespace
	var out []CredentialSecret
	hosts := map[string]bool{}
	for _, name := range p.ModelEndpoints {
		if e, ok := c.Endpoints[name]; ok && !hosts[e.Host()] {
			hosts[e.Host()] = true
			out = append(out, EndpointSecret(ns, name, e))
		}
	}
	for _, host := range p.GitHosts {
		if host == "" {
			continue
		}
		auth := p.GitAuth[host]
		header, prefix := hostAuthHeader(auth.Header, auth.Prefix, true)
		out = append(out, CredentialSecret{
			Kind:       CredentialGit,
			Source:     host,
			Hosts:      []string{host},
			Credential: egress.Credential{Header: header, Prefix: prefix, Secret: secretOverride(GitCredentialRef(ns, profile, host), auth.SecretName, auth.SecretKey)},
			Optional:   true,
		})
	}
	for _, host := range slices.Sorted(maps.Keys(p.MCPAuth)) {
		auth := p.MCPAuth[host]
		header, prefix := hostAuthHeader(auth.Header, auth.Prefix, false)
		out = append(out, CredentialSecret{
			Kind:       CredentialMCP,
			Source:     host,
			Hosts:      []string{host},
			Credential: egress.Credential{Header: header, Prefix: prefix, Secret: secretOverride(MCPCredentialRef(ns, profile, host), auth.SecretName, auth.SecretKey)},
		})
	}
	for i, rule := range p.ExtraRules {
		var ruleHosts []string
		for _, h := range rule.GetHttps().GetHostnames() {
			ruleHosts = append(ruleHosts, egress.NormalizeHost(h))
		}
		for j, h := range rule.GetHttps().GetEffects().GetReplaceHeaders() {
			// Load rejects an unparseable URI.
			ref, err := egress.ParseSecretURI(h.GetCredentialUri())
			if err != nil {
				continue
			}
			out = append(out, CredentialSecret{
				Kind:        CredentialExtraRule,
				RuleIndex:   i,
				HeaderIndex: j,
				Hosts:       ruleHosts,
				Credential:  egress.Credential{Header: h.GetHeader(), Prefix: h.GetPrefix(), Secret: ref},
			})
		}
	}
	return out
}

// BindingSecrets lists the credential Secrets an agent binding injects.
func BindingSecrets(namespace, agentID string, b Binding) []CredentialSecret {
	out := make([]CredentialSecret, 0, len(b.Credentials))
	for _, c := range b.Credentials {
		host := egress.NormalizeHost(c.Host)
		header, prefix := hostAuthHeader(c.Header, c.Prefix, false)
		out = append(out, CredentialSecret{
			Kind:       CredentialAgent,
			Source:     host,
			Hosts:      []string{host},
			Credential: egress.Credential{Header: header, Prefix: prefix, Secret: secretOverride(AgentCredentialRef(namespace, agentID, host), c.SecretName, c.SecretKey)},
		})
	}
	return out
}

func hostAuthHeader(header string, prefix *string, git bool) (string, string) {
	header = cmp.Or(header, "Authorization")
	return header, egress.AuthPrefix(header, prefix, git)
}
