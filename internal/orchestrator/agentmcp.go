package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

// mcpServer is the subset of an OpenCode MCP server entry the bridge reads
// and writes.
type mcpServer struct {
	Type        string            `json:"type"`
	Command     []string          `json:"command,omitempty"`
	Environment map[string]string `json:"environment,omitempty"`
	URL         string            `json:"url,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
}

// agentMCPServers translates the claim's agent.mcp_config (OpenCode-native or
// Claude-style entries) and filters it against the profile. It returns the
// kept servers and a notice per dropped server or stripped field.
//
// The filter is a security boundary: a remote server is kept only when its
// host is allowlisted (the egress gateway allows exactly those hosts), and a
// local server only when the profile opts in. Inline headers and env are
// stripped, since Multica merges the servers' credentials into them.
func agentMCPServers(raw json.RawMessage, p config.Profile) (map[string]mcpServer, []string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]mcpServer{}, nil, nil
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

	servers := map[string]mcpServer{}
	var notices []string
	drop := func(name, format string, args ...any) {
		notices = append(notices, fmt.Sprintf("MCP server %q dropped: %s", name, fmt.Sprintf(format, args...)))
	}
	keep := func(name string, entry mcpServer) {
		if issue := validateMCPServer(entry); issue != "" {
			drop(name, "%s", issue)
			return
		}
		switch {
		case entry.Type == "local" && !p.MCPLocal:
			drop(name, "local (command) servers are disabled on this runtime profile")
		case entry.Type == "remote" && !allow[mcpHost(entry.URL)]:
			drop(name, "host %q is not allowlisted by the runtime profile", mcpHost(entry.URL))
		default:
			var stripped []string
			servers[name], stripped = stripMCPSecrets(name, entry, p)
			notices = append(notices, stripped...)
		}
	}

	for _, name := range slices.Sorted(maps.Keys(payload.MCP)) {
		var entry mcpServer
		if err := json.Unmarshal(payload.MCP[name], &entry); err != nil {
			drop(name, "malformed entry (%v)", err)
			continue
		}
		keep(name, entry)
	}

	for _, name := range slices.Sorted(maps.Keys(payload.MCPServers)) {
		rawServer := payload.MCPServers[name]
		if _, ok := rawServer["enabled"]; ok && len(rawServer) == 1 {
			drop(name, "enable/disable overrides are not supported")
			continue
		}
		entry, err := translateClaudeMCPServer(rawServer)
		if err != nil {
			drop(name, "%v", err)
			continue
		}
		keep(name, entry)
	}
	return servers, notices, nil
}

// stripMCPSecrets removes the entry's inline headers and env so no
// agent-supplied credential enters the sandbox. Non-credential headers go too:
// the bridge cannot tell them apart.
func stripMCPSecrets(name string, entry mcpServer, p config.Profile) (mcpServer, []string) {
	var notices []string
	if len(entry.Headers) > 0 {
		entry.Headers = nil
		if host := mcpHost(entry.URL); !hasMCPCredential(host, p) {
			notices = append(notices, fmt.Sprintf("MCP server %q: its inline headers were removed (credentials never enter the sandbox); declare an MCP credential for host %q on the runtime profile", name, host))
		}
	}
	if len(entry.Environment) > 0 {
		entry.Environment = nil
		notices = append(notices, fmt.Sprintf("MCP server %q: its env was removed (local server env is not passed on this runtime); the command still runs", name))
	}
	return entry, notices
}

// hasMCPCredential reports whether the gateway authenticates requests to host:
// an mcp_auth credential, or the model provider's rule via mcp_share_model_host.
func hasMCPCredential(host string, p config.Profile) bool {
	if _, ok := p.MCPAuth[host]; ok {
		return true
	}
	return p.MCPShareModelHost && host == p.ModelHost()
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

// validateMCPServer checks an entry against OpenCode's MCP schema subset and
// returns the problem, or "" when the entry is writable.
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

// mcpHost returns the lowercase hostname of a remote MCP server URL.
func mcpHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// injectMCPPlaceholders makes every remote server on a host with an operator
// credential (mcp_auth) send the placeholder auth header. The egress gateway
// replaces it with the real credential, so the workspace never holds secret
// material. Hosts shared with the model provider (mcp_share_model_host) are
// skipped: OpenCode's provider config already authenticates there.
func injectMCPPlaceholders(mcp map[string]mcpServer, p config.Profile) {
	for name, entry := range mcp {
		if entry.Type != "remote" {
			continue
		}
		host := mcpHost(entry.URL)
		cred, ok := p.MCPAuth[host]
		if host == "" || !ok || (p.MCPShareModelHost && host == p.ModelHost()) {
			continue
		}
		header, prefix := cred.AuthHeader()
		entry.Headers = maps.Clone(entry.Headers)
		if entry.Headers == nil {
			entry.Headers = map[string]string{}
		}
		entry.Headers[header] = prefix + kube.EgressHeaderPlaceholder
		mcp[name] = entry
	}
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
