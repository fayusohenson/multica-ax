package substrate

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

// PlaceholderSecretValue is written by `setup` for a credential Secret that has
// not been populated yet. `setup --check` warns (rather than fails) when it
// finds this value, and the runtime resolves whatever the operator stores
// later without a restart.
const PlaceholderSecretValue = "PLACEHOLDER-ROTATE-ME"

// maxSecretName is the DNS-1123 subdomain length limit.
const maxSecretName = 253

// maxSecretLabel is the DNS-1123 label length limit.
const maxSecretLabel = 63

// secretNameHashLen is the number of hex characters from sha256 appended when
// sanitization changes the input (8 hex chars = 32 bits of collision safety).
const secretNameHashLen = 8

// GitCredentialRef names the per-profile, per-git-host Secret an egress rule
// references: multica-<profile>-git-<host> under key "token". The value is
// base64("<username>:<pat>") because the rule's Authorization prefix is
// "Basic "; setup creates a placeholder only, and the operator stores the real
// basic-auth-encoded PAT.
func GitCredentialRef(namespace, profileName, host string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-git-%s", profileName, host)),
		Key:       "token",
	}
}

// ModelCredentialRef names the per-profile model-provider Secret an egress rule
// references: multica-<profile>-model under key "api-key". The value is the raw
// provider key; the rule's header/prefix comes from ModelAuthHeader (Bearer by
// default, provider-specific for Anthropic and Google).
func ModelCredentialRef(namespace, profileName string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-model", profileName)),
		Key:       "api-key",
	}
}

// TaskTokenCredentialRef names the per-actor, per-run task-token Secret the
// Multica attachment-download egress rule references:
// multica-task-token-<actor> under key "token". The bridge rewrites the value
// at run boundaries and never hands the token into the sandbox.
func TaskTokenCredentialRef(namespace, actorName string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName("multica-task-token-" + actorName),
		Key:       "token",
	}
}

// AgentCredentialRef names the per-agent, per-host egress credential Secret:
// multica-agent-cred-<agentID>-<host> under key "token". The value format
// follows the rule's prefix (raw key for Bearer, base64("user:pat") for
// Basic). Agent-scoped by construction: only runs of that agent get the
// egress rule, so other agents on the same profile never see the credential.
func AgentCredentialRef(namespace, agentID, host string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-agent-cred-%s-%s", agentID, host)),
		Key:       "token",
	}
}

// ModelHost exposes profile -> model-provider hostname mapping to setup.
func ModelHost(p config.Profile) string {
	return modelProviderHost(p)
}

// MCPCredentialRef names the per-profile MCP egress credential Secret:
// multica-<profile>-mcp-<host> under key "token". The value format follows
// the rule's prefix (raw key for Bearer, base64("user:pat") for Basic). The
// operator's SecretName/SecretKey overrides (config MCPCredential) replace
// the deterministic name when the credential already lives in an
// operator-managed Secret. Operator-declared and profile-scoped: every actor
// of the profile gets the egress rule.
func MCPCredentialRef(namespace, profileName, host string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-mcp-%s", profileName, host)),
		Key:       "token",
	}
}

// EgressHostFromURL returns the hostname (no port) of a configured URL. It
// returns "" when the value is empty or cannot be parsed as an absolute URL.
func EgressHostFromURL(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// SanitizeSecretName turns an arbitrary profile/host/actor-derived name into a
// deterministic DNS-1123 subdomain (dots allowed, lowercase alphanumeric plus
// '-'). When normalization changes the input (including truncation), it appends
// "-" plus the first 8 hex characters of sha256(input) so distinct inputs
// cannot collapse onto the same Secret name. The result is at most 253
// characters and is stable across processes.
func SanitizeSecretName(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	lastDash := false
	lastDot := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		valid := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.'
		if !valid {
			c = '-'
		}
		// Collapse repeated separators: DNS labels must be non-empty.
		if c == '-' {
			if lastDash {
				continue
			}
			lastDash = true
			lastDot = false
		} else if c == '.' {
			if lastDot {
				continue
			}
			lastDot = true
			lastDash = false
		} else {
			lastDash = false
			lastDot = false
		}
		b.WriteByte(c)
	}

	base := strings.Trim(b.String(), "-.")
	changed := base != name
	if base == "" {
		changed = true
	}
	if len(base) > maxSecretName {
		changed = true
	}
	// A label that must be shortened is also a normalization: without the hash
	// suffix, "a"*70 and "a"*63 would collapse onto the same Secret name.
	for label := range strings.SplitSeq(base, ".") {
		if len(label) > maxSecretLabel {
			changed = true
			break
		}
	}

	limit := maxSecretName
	if changed {
		limit = maxSecretName - (secretNameHashLen + 1)
	}
	if len(base) > limit {
		base = strings.TrimRight(base[:limit], "-.")
	}
	if base == "" {
		base = "x"
	}
	suffix := ""
	if changed {
		sum := sha256.Sum256([]byte(name))
		suffix = "-" + hex.EncodeToString(sum[:])[:secretNameHashLen]
		base += suffix
	}
	return truncateLabels(base, suffix)
}

// truncateLabels shortens every DNS label to 63 bytes while preserving the
// deterministic hash suffix inside the final label. It keeps names valid
// subdomains instead of emitting one over-long label.
func truncateLabels(name, suffix string) string {
	labels := strings.Split(name, ".")
	for i, label := range labels {
		if len(label) <= maxSecretLabel {
			continue
		}
		if i == len(labels)-1 && suffix != "" && strings.HasSuffix(label, suffix) {
			prefix := strings.TrimRight(label[:maxSecretLabel-len(suffix)], "-")
			if prefix == "" {
				prefix = "x"
			}
			labels[i] = prefix + suffix
			continue
		}
		label = strings.TrimRight(label[:maxSecretLabel], "-")
		if label == "" {
			label = "x"
		}
		labels[i] = label
	}
	return strings.Join(labels, ".")
}
