package orchestrator

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/gateway"
)

// agentMCPServers translates the claim's agent.mcp_config (OpenCode-native or
// Claude-style entries) and filters it against the profile. It returns the
// kept servers and a notice per dropped server or stripped field.
//
// The filter is a security boundary: a remote server is kept only when its
// host is allowlisted (the egress gateway allows exactly those hosts), and a
// local server only when the profile opts in. Inline headers and env are
// stripped, since Multica merges the servers' credentials into them.
func agentMCPServers(raw json.RawMessage, p config.Profile, owners map[string]gateway.Source) (map[string]agentapi.MCPServer, []string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]agentapi.MCPServer{}, nil, nil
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
		allow[egress.NormalizeHost(host)] = true
	}

	servers := map[string]agentapi.MCPServer{}
	var notices []string
	drop := func(name, format string, args ...any) {
		notices = append(notices, fmt.Sprintf("MCP server %q dropped: %s", name, fmt.Sprintf(format, args...)))
	}
	keep := func(name string, entry agentapi.MCPServer) {
		if issue := validateMCPServer(entry); issue != "" {
			drop(name, "%s", issue)
			return
		}
		switch {
		case entry.Type == agentapi.MCPLocal && !p.MCPLocal:
			drop(name, "local (command) servers are disabled on this runtime profile")
		case entry.Type == agentapi.MCPRemote && !allow[mcpHost(entry.URL)]:
			drop(name, "host %q is not allowlisted by the runtime profile", mcpHost(entry.URL))
		default:
			var stripped []string
			servers[name], stripped = stripMCPSecrets(name, entry, owners)
			notices = append(notices, stripped...)
		}
	}

	for _, name := range slices.Sorted(maps.Keys(payload.MCP)) {
		// OpenCode's entry names the local server env "environment".
		var entry struct {
			agentapi.MCPServer
			Environment map[string]string `json:"environment"`
			Enabled     *bool             `json:"enabled"`
		}
		if err := json.Unmarshal(payload.MCP[name], &entry); err != nil {
			drop(name, "malformed entry (%v)", err)
			continue
		}
		if entry.Enabled != nil && !*entry.Enabled {
			drop(name, "disabled")
			continue
		}
		entry.Env = entry.Environment
		keep(name, entry.MCPServer)
	}

	for _, name := range slices.Sorted(maps.Keys(payload.MCPServers)) {
		rawServer := payload.MCPServers[name]
		if _, ok := rawServer["enabled"]; ok && len(rawServer) == 1 {
			drop(name, "enable/disable overrides are not supported")
			continue
		}
		if enabled, ok := rawServer["enabled"].(bool); ok && !enabled {
			drop(name, "disabled")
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
func stripMCPSecrets(name string, entry agentapi.MCPServer, owners map[string]gateway.Source) (agentapi.MCPServer, []string) {
	var notices []string
	if len(entry.Headers) > 0 {
		entry.Headers = nil
		if host := mcpHost(entry.URL); !gatewayAuthenticatesMCP(owners[host]) {
			notices = append(notices, fmt.Sprintf("MCP server %q: its inline headers were removed (credentials never enter the sandbox); declare an MCP credential for host %q on the runtime profile", name, host))
		}
	}
	if len(entry.Env) > 0 {
		entry.Env = nil
		notices = append(notices, fmt.Sprintf("MCP server %q: its env was removed (local server env is not passed on this runtime); the command still runs", name))
	}
	return entry, notices
}

// translateClaudeMCPServer converts one Claude-style mcpServers entry (url ->
// remote, command -> local array).
func translateClaudeMCPServer(raw map[string]any) (agentapi.MCPServer, error) {
	var entry agentapi.MCPServer
	switch {
	case raw["url"] != nil:
		text, ok := raw["url"].(string)
		if !ok {
			return entry, errors.New("url is not a string")
		}
		entry.Type = agentapi.MCPRemote
		entry.URL = text
		if kind, _ := raw["type"].(string); strings.EqualFold(kind, agentapi.MCPTransportSSE) {
			entry.Transport = agentapi.MCPTransportSSE
		}
		if headers, ok := raw["headers"].(map[string]any); ok {
			entry.Headers = stringMap(headers)
		}
	case raw["command"] != nil:
		entry.Type = agentapi.MCPLocal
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
		if rawArgs, present := raw["args"]; present {
			args, ok := rawArgs.([]any)
			if !ok {
				return entry, errors.New("args is not an array")
			}
			for _, arg := range args {
				text, ok := arg.(string)
				if !ok {
					return entry, errors.New("args contains a non-string element")
				}
				entry.Command = append(entry.Command, text)
			}
		}
		if env, ok := raw["env"].(map[string]any); ok {
			entry.Env = stringMap(env)
		}
	default:
		return entry, errors.New("entry has neither url nor command")
	}
	return entry, nil
}

// validateMCPServer checks an entry against OpenCode's MCP schema subset and
// returns the problem, or "" when the entry is writable.
func validateMCPServer(entry agentapi.MCPServer) string {
	switch entry.Type {
	case agentapi.MCPLocal:
		if len(entry.Command) == 0 {
			return "local server missing command"
		}
	case agentapi.MCPRemote:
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

func mcpHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return egress.NormalizeHost(u.Hostname())
}

// gatewayAuthenticatesMCP reports whether MCP traffic to a host owned by src
// is authenticated by the gateway: an mcp_auth or agent credential, or a model
// endpoint's rule under mcp_share_model_host.
func gatewayAuthenticatesMCP(src gateway.Source) bool {
	return src == gateway.SourceMCPAuth || src == gateway.SourceAgent || src == gateway.SourceEndpoint
}

// injectMCPPlaceholders makes every remote server on a gateway-authenticated
// host send that rule's header with the placeholder. The egress gateway only
// replaces headers the request carries, so without it the call goes out
// unauthenticated; the workspace never holds secret material.
func injectMCPPlaceholders(mcp map[string]agentapi.MCPServer, gw gateway.Derived) {
	for name, entry := range mcp {
		if entry.Type != agentapi.MCPRemote {
			continue
		}
		host := mcpHost(entry.URL)
		if !gatewayAuthenticatesMCP(gw.Owners[host]) {
			continue
		}
		cred := gw.Credentials[host]
		entry.Headers = maps.Clone(entry.Headers)
		if entry.Headers == nil {
			entry.Headers = map[string]string{}
		}
		entry.Headers[cred.Header] = cred.Prefix + agentapi.CredentialPlaceholder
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
