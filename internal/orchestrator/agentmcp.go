package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Agent-configured MCP servers. The claim's agent.mcp_config is translated to
// OpenCode's config schema, filtered against the profile's egress allowlist,
// and written into the actor workspace per run (owned config key "mcp").
// OpenCode hot-reloads MCP config, so a written server connects without a
// server restart.

// mcpServer is one OpenCode MCP server entry (the subset the bridge writes).
type mcpServer struct {
	Type        string            `json:"type"`
	Command     []string          `json:"command,omitempty"`
	Environment map[string]string `json:"environment,omitempty"`
	URL         string            `json:"url,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
}

// agentMCPServers translates and filters the claim's MCP config against the
// profile's allowlist. It returns the servers to write into the actor config
// (each as its raw JSON entry: OpenCode-native shape passes through with all
// its fields, Claude-style entries are translated) and a notice per dropped
// server (surfaced in the run prompt, so the user sees why a configured
// server is absent).
//
// Filtering is the security boundary: a remote server is honored only when
// its host is allowlisted by the profile (the egress policy allows exactly
// those hosts), and a local (command) server only when the profile opted in.
// Everything else runs nowhere — the sandbox's egress policy would deny it.
func agentMCPServers(raw json.RawMessage, p config.Profile) (map[string]json.RawMessage, []string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]json.RawMessage{}, nil, nil
	}
	var payload struct {
		MCPServers map[string]map[string]any  `json:"mcpServers"`
		MCP        map[string]json.RawMessage `json:"mcp"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, nil, fmt.Errorf("orchestrator: parse agent mcp_config: %w", err)
	}

	allow := map[string]bool{}
	for _, host := range p.MCPHosts {
		allow[strings.ToLower(strings.TrimSpace(host))] = true
	}

	servers := map[string]json.RawMessage{}
	var notices []string
	addNotice := func(name, format string, args ...any) {
		notices = append(notices, fmt.Sprintf("MCP server %q dropped: %s", name, fmt.Sprintf(format, args...)))
	}
	keep := func(name string, entry mcpServer, rawEntry json.RawMessage) bool {
		if issue := validateMCPServer(entry); issue != "" {
			addNotice(name, "%s", issue)
			return false
		}
		if entry.Type == "local" && !p.MCPLocal {
			addNotice(name, "local (command) servers are disabled on this runtime profile")
			return false
		}
		if entry.Type == "remote" && !allow[mcpHost(entry.URL)] {
			addNotice(name, "host %q is not allowlisted by the runtime profile", mcpHost(entry.URL))
			return false
		}
		servers[name] = rawEntry
		return true
	}

	for _, name := range sortedKeys(payload.MCP) {
		// OpenCode-native shape: validate the essentials and preserve the
		// entry verbatim (enabled, oauth, timeout and future fields survive).
		var entry mcpServer
		if err := json.Unmarshal(payload.MCP[name], &entry); err != nil {
			addNotice(name, "malformed entry (%v)", err)
			continue
		}
		keep(name, entry, payload.MCP[name])
	}

	for _, name := range sortedKeys(payload.MCPServers) {
		rawServer := payload.MCPServers[name]
		if _, onlyEnabled := onlyKey(rawServer, "enabled"); onlyEnabled {
			addNotice(name, "enable/disable overrides are not supported")
			continue
		}
		entry, err := translateClaudeMCPServer(rawServer)
		if err != nil {
			addNotice(name, "%v", err)
			continue
		}
		encoded, err := json.Marshal(entry)
		if err != nil {
			addNotice(name, "malformed entry (%v)", err)
			continue
		}
		keep(name, entry, encoded)
	}
	return servers, notices, nil
}

// translateClaudeMCPServer converts one Claude-style mcpServers entry into
// OpenCode's shape (url -> remote, command -> local array, env renamed).
func translateClaudeMCPServer(raw map[string]any) (mcpServer, error) {
	var entry mcpServer
	switch {
	case raw["url"] != nil:
		text, ok := raw["url"].(string)
		if !ok {
			return entry, errors.New("url is not a string")
		}
		entry.Type = "remote"
		entry.URL = text
		if headers, ok := raw["headers"].(map[string]any); ok {
			entry.Headers = stringMap(headers)
		}
	case raw["command"] != nil:
		entry.Type = "local"
		switch command := raw["command"].(type) {
		case string:
			entry.Command = []string{command}
		case []any:
			for _, part := range command {
				text, ok := part.(string)
				if !ok {
					return entry, errors.New("command contains a non-string element")
				}
				entry.Command = append(entry.Command, text)
			}
		default:
			return entry, errors.New("command is neither a string nor an array")
		}
		if len(entry.Command) == 0 {
			return entry, errors.New("local server missing command")
		}
		if env, ok := raw["env"].(map[string]any); ok {
			entry.Environment = stringMap(env)
		}
	default:
		return entry, errors.New("entry has neither url nor command")
	}
	return entry, nil
}

// validateMCPServer checks one translated entry against OpenCode's MCP schema
// subset. It returns "" when the entry is writable.
func validateMCPServer(entry mcpServer) string {
	switch entry.Type {
	case "local":
		if len(entry.Command) == 0 {
			return "local server missing command"
		}
	case "remote":
		u, err := url.Parse(entry.URL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Sprintf("remote server has an unusable url %q", entry.URL)
		}
		if u.Scheme != "https" {
			return fmt.Sprintf("remote server url must be https, got %q", u.Scheme)
		}
	default:
		return fmt.Sprintf("unknown server type %q", entry.Type)
	}
	return ""
}

// mcpHost extracts the lowercase hostname of a remote MCP server URL.
func mcpHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// injectMCPPlaceholders rewrites the profile's MCP entries so every server
// whose host carries an operator credential (config mcp_auth) sends the
// placeholder header: the egress gateway discards the value it receives and
// forwards the credential instead, so the actor workspace never carries
// credential material. Agent-supplied header values on a credentialed host
// are discarded by the gateway anyway; writing the placeholder keeps the
// workspace config honest. Hosts covered by mcp_share_model_host are left
// untouched — OpenCode's provider config already sends a valid Authorization
// shape on the model host, under the model rule.
//
// Entries are re-encoded generically so native OpenCode fields beyond the
// bridge's mcpServer subset survive the header addition.
func injectMCPPlaceholders(mcp map[string]json.RawMessage, p config.Profile) {
	for name, raw := range mcp {
		var generic map[string]json.RawMessage
		if err := json.Unmarshal(raw, &generic); err != nil {
			continue // malformed entries are dropped by the agent filter; leave them
		}
		var entry mcpServer
		if err := json.Unmarshal(raw, &entry); err != nil || entry.Type != "remote" {
			continue // local servers carry no per-request header
		}
		host := mcpHost(entry.URL)
		if host == "" {
			continue
		}
		cred, ok := p.MCPAuth[host]
		if !ok {
			continue
		}
		if p.MCPShareModelHost && host == p.ModelHost() {
			continue
		}
		header, prefix := substrate.MCPAuthHeader(cred)
		headers := map[string]string{}
		if rawHeaders, ok := generic["headers"]; ok {
			_ = json.Unmarshal(rawHeaders, &headers)
		}
		headers[header] = prefix + substrate.EgressHeaderPlaceholder
		encodedHeaders, err := json.Marshal(headers)
		if err != nil {
			continue
		}
		generic["headers"] = encodedHeaders
		if encoded, err := json.Marshal(generic); err == nil {
			mcp[name] = encoded
		}
	}
}

func onlyKey(m map[string]any, key string) (any, bool) {
	if len(m) != 1 {
		return nil, false
	}
	value, ok := m[key]
	return value, ok
}

func stringMap(raw map[string]any) map[string]string {
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if text, ok := v.(string); ok {
			out[k] = text
		}
	}
	return out
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
