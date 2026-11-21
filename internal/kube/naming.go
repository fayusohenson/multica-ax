package kube

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// PlaceholderSecretValue is what setup writes into a credential Secret the
// operator has not populated yet; `setup --check` warns when it finds it.
const PlaceholderSecretValue = "PLACEHOLDER-ROTATE-ME"

// DNS-1123 limits, and the sha256 hex prefix length appended to names that
// sanitization changed.
const (
	maxSecretName     = 253
	maxSecretLabel    = 63
	secretNameHashLen = 8
)

// GitCredentialRef names the Secret for a profile's git host:
// multica-<profile>-git-<host>, key "token", holding base64("<user>:<pat>")
// because the rule's prefix is "Basic ".
func GitCredentialRef(namespace, profileName, host string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-git-%s", profileName, host)),
		Key:       "token",
	}
}

// ModelCredentialRef names the Secret for a profile's model provider key:
// multica-<profile>-model, key "api-key", holding the raw provider key.
func ModelCredentialRef(namespace, profileName string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-model", profileName)),
		Key:       "api-key",
	}
}

// TaskTokenCredentialRef names the per-actor task-token Secret:
// multica-task-token-<actor>, key "token". The bridge rewrites it at run
// boundaries.
func TaskTokenCredentialRef(namespace, actorName string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName("multica-task-token-" + actorName),
		Key:       "token",
	}
}

// AgentCredentialRef names the agent-scoped credential Secret for host:
// multica-agent-cred-<agentID>-<host>, key "token".
func AgentCredentialRef(namespace, agentID, host string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-agent-cred-%s-%s", agentID, host)),
		Key:       "token",
	}
}

// MCPCredentialRef names the profile's MCP credential Secret for host:
// multica-<profile>-mcp-<host>, key "token". config.HostAuth may
// override it.
func MCPCredentialRef(namespace, profileName, host string) CredentialRef {
	return CredentialRef{
		Namespace: namespace,
		Secret:    SanitizeSecretName(fmt.Sprintf("multica-%s-mcp-%s", profileName, host)),
		Key:       "token",
	}
}

// SanitizeSecretName deterministically maps name to a valid DNS-1123
// subdomain of at most 253 characters. When sanitizing changes the input
// (including truncation), "-" plus a short sha256 of the input is appended so
// distinct inputs cannot collide.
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
		// Collapse repeated separators: DNS labels must be non-empty.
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

	limit := maxSecretName
	if changed {
		limit -= secretNameHashLen + 1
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

// truncateLabels shortens every DNS label to 63 bytes, keeping the hash
// suffix intact at the end of the final label.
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
