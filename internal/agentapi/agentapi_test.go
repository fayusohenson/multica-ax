package agentapi

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func testEndpoint() *Endpoint {
	return &Endpoint{Name: "gw-1", Type: EndpointOpenAIResponses, BaseURL: "https://gw.example/v1", AuthHeader: "Authorization", Model: "gpt-5"}
}

func TestRunConfigValidate(t *testing.T) {
	require.ErrorContains(t, RunConfig{}.Validate(), "endpoint is required")
	require.NoError(t, RunConfig{Endpoint: testEndpoint()}.Validate())
	require.NoError(t, RunConfig{Endpoint: testEndpoint(), ThinkingLevel: "xhigh", ServiceTier: "priority"}.Validate())
	for _, bad := range []string{"high --x", `a"b`, "a\nb", "a=b", strings.Repeat("a", 65)} {
		require.Error(t, RunConfig{Endpoint: testEndpoint(), ThinkingLevel: bad}.Validate(), bad)
		require.Error(t, RunConfig{Endpoint: testEndpoint(), ServiceTier: bad}.Validate(), bad)
	}
}

func TestRunConfigValidateMCPServers(t *testing.T) {
	require.NoError(t, RunConfig{Endpoint: testEndpoint(), MCPServers: map[string]MCPServer{
		"r": {Type: MCPRemote, URL: "https://mcp.example"},
		"l": {Type: MCPLocal, Command: []string{"srv"}},
	}}.Validate())
	require.ErrorContains(t, RunConfig{Endpoint: testEndpoint(), MCPServers: map[string]MCPServer{"x": {Type: "stdio"}}}.Validate(), "unknown type")
	require.ErrorContains(t, RunConfig{Endpoint: testEndpoint(), MCPServers: map[string]MCPServer{"x": {Type: MCPLocal}}}.Validate(), "no command")
}

func TestCapabilitiesAccepts(t *testing.T) {
	opencode, _ := HarnessCapabilities(HarnessOpenCode)
	require.True(t, opencode.AcceptsAnyEndpoint())
	require.True(t, opencode.Accepts(EndpointGoogle, "api-key"))
	require.Equal(t, "any model endpoint", opencode.Requirement())

	claude, _ := HarnessCapabilities(HarnessClaudeCode)
	require.False(t, claude.AcceptsAnyEndpoint())
	require.True(t, claude.Accepts(EndpointAnthropic, "x-api-key"))
	require.True(t, claude.Accepts(EndpointAnthropic, "authorization"))
	require.False(t, claude.Accepts(EndpointAnthropic, "api-key"))
	require.False(t, claude.Accepts(EndpointOpenAIResponses, "Authorization"))

	codex, _ := HarnessCapabilities(HarnessCodex)
	require.True(t, codex.Accepts(EndpointOpenAIResponses, "Authorization"))
	require.False(t, codex.Accepts(EndpointOpenAIChat, "Authorization"))
	require.Equal(t, "an openai-responses endpoint authenticated by an Authorization bearer token", codex.Requirement())

	require.False(t, opencode.AcceptsModelID("m#v"), "OpenCode reads '#' as its variant separator")
	require.True(t, opencode.AcceptsModelID("org/m"))
	require.True(t, claude.AcceptsModelID("m#v"))

	_, ok := HarnessCapabilities("aider")
	require.False(t, ok)
}

func TestRunConfigValidateEndpoint(t *testing.T) {
	valid := testEndpoint
	require.NoError(t, RunConfig{Endpoint: valid()}.Validate())
	for _, typ := range []string{EndpointAnthropic, EndpointOpenAIChat, EndpointGoogle} {
		e := valid()
		e.Type = typ
		require.NoError(t, RunConfig{Endpoint: e}.Validate(), typ)
	}
	for _, h := range []string{"x-api-key", "X-Goog-Api-Key", "authorization", "api-key", "X-Portkey-Api-Key", "x_key"} {
		e := valid()
		e.AuthHeader = h
		require.NoError(t, RunConfig{Endpoint: e}.Validate(), h)
	}

	for name, mutate := range map[string]func(*Endpoint){
		"empty name":      func(e *Endpoint) { e.Name = "" },
		"upper name":      func(e *Endpoint) { e.Name = "GW" },
		"slash name":      func(e *Endpoint) { e.Name = "a/b" },
		"long name":       func(e *Endpoint) { e.Name = strings.Repeat("a", 64) },
		"type":            func(e *Endpoint) { e.Type = "openai" },
		"http":            func(e *Endpoint) { e.BaseURL = "http://gw.example/v1" },
		"no host":         func(e *Endpoint) { e.BaseURL = "https:///v1" },
		"userinfo":        func(e *Endpoint) { e.BaseURL = "https://u:p@gw.example/v1" },
		"query":           func(e *Endpoint) { e.BaseURL = "https://gw.example/v1?key=x" },
		"empty query":     func(e *Endpoint) { e.BaseURL = "https://gw.example/v1?" },
		"fragment":        func(e *Endpoint) { e.BaseURL = "https://gw.example/v1#x" },
		"newline url":     func(e *Endpoint) { e.BaseURL = "https://gw.example/v1\n" },
		"header space":    func(e *Endpoint) { e.AuthHeader = "api key" },
		"header colon":    func(e *Endpoint) { e.AuthHeader = "api-key:" },
		"header newline":  func(e *Endpoint) { e.AuthHeader = "a\nb" },
		"dash model":      func(e *Endpoint) { e.Model = "-m" },
		"empty model":     func(e *Endpoint) { e.Model = "" },
		"newline model":   func(e *Endpoint) { e.Model = "gpt\nx" },
		"control model":   func(e *Endpoint) { e.Model = "gpt\x00" },
		"empty auth head": func(e *Endpoint) { e.AuthHeader = "" },
	} {
		e := valid()
		mutate(e)
		require.Error(t, RunConfig{Endpoint: e}.Validate(), name)
	}
}

func TestTaskToken(t *testing.T) {
	tok := TaskToken("key", "space", "task-1")
	require.Equal(t, tok, TaskToken("key", "space", "task-1"))
	require.Len(t, tok, 64)
	require.NotEqual(t, tok, TaskToken("key", "space", "task-2"))
	require.NotEqual(t, tok, TaskToken("key", "other", "task-1"))
	require.NotEqual(t, tok, TaskToken("other", "space", "task-1"))
}
