package orchestrator

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

func TestTranslateClaudeMCPServer(t *testing.T) {
	tests := []struct {
		name string
		raw  map[string]any
		want agentapi.MCPServer
		err  string
	}{
		{
			name: "args appended to command",
			raw:  map[string]any{"command": "npx", "args": []any{"-y", "pkg"}},
			want: agentapi.MCPServer{Type: agentapi.MCPLocal, Command: []string{"npx", "-y", "pkg"}},
		},
		{
			name: "non-string arg",
			raw:  map[string]any{"command": "npx", "args": []any{"-y", 1.0}},
			err:  "args contains a non-string element",
		},
		{
			name: "args not an array",
			raw:  map[string]any{"command": "npx", "args": "-y"},
			err:  "args is not an array",
		},
		{
			name: "sse remote",
			raw:  map[string]any{"type": "sse", "url": "https://mcp.example.com/sse"},
			want: agentapi.MCPServer{Type: agentapi.MCPRemote, URL: "https://mcp.example.com/sse", Transport: agentapi.MCPTransportSSE},
		},
		{
			name: "http remote",
			raw:  map[string]any{"type": "http", "url": "https://mcp.example.com/mcp"},
			want: agentapi.MCPServer{Type: agentapi.MCPRemote, URL: "https://mcp.example.com/mcp"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := translateClaudeMCPServer(tt.raw)
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestAgentMCPServers_DisabledEntriesDropped(t *testing.T) {
	p := testConfig().Profiles["default"]
	owners := gatewayFor(t, p, nil).Owners
	for _, raw := range []string{
		`{"mcpServers":{"s":{"url":"https://mcp.example.com/v1","enabled":false}}}`,
		`{"mcp":{"s":{"type":"remote","url":"https://mcp.example.com/v1","enabled":false}}}`,
	} {
		servers, notices, err := agentMCPServers([]byte(raw), p, owners)
		require.NoError(t, err)
		require.Empty(t, servers)
		require.Len(t, notices, 1)
		require.Contains(t, notices[0], "disabled")
	}
}
