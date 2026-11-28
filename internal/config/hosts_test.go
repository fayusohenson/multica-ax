package config

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/identity"
)

func TestHosts(t *testing.T) {
	var cfg Config
	cfg.Multica.WorkspaceID = "ws-1"
	cfg.Multica.BridgeName = "Multica AX"
	cfg.Endpoints = map[string]ModelEndpoint{
		"anthropic": {Type: agentapi.EndpointAnthropic},
		"openai":    {Type: agentapi.EndpointOpenAIResponses},
	}
	cfg.Profiles = map[string]Profile{
		"claude": {DisplayName: "Claude Host", ModelEndpoints: []string{"anthropic", "openai"}},
		"codex":  {DisplayName: "codex", ModelEndpoints: []string{"openai"}, Harnesses: []string{agentapi.HarnessCodex}},
	}

	require.Equal(t, []identity.Host{
		{Profile: "claude", DaemonID: identity.NativeDaemonID("ws-1", "Multica AX", "claude"), DeviceName: "Claude Host", Runtimes: []identity.Runtime{
			{Harness: agentapi.HarnessClaudeCode, Name: "Claude Code", Provider: "claude"},
			{Harness: agentapi.HarnessCodex, Name: "Codex", Provider: "codex"},
			{Harness: agentapi.HarnessOpenCode, Name: "OpenCode", Provider: "opencode"},
		}},
		{Profile: "codex", DaemonID: identity.NativeDaemonID("ws-1", "Multica AX", "codex"), DeviceName: "codex", Runtimes: []identity.Runtime{
			{Harness: agentapi.HarnessCodex, Name: "Codex", Provider: "codex"},
		}},
	}, cfg.Hosts())
}

// Runtimes are registered per profile at startup, so a change to the runtime
// set is named for the refusal.
func TestRuntimeChanges(t *testing.T) {
	base := func() Config {
		var cfg Config
		cfg.Endpoints = map[string]ModelEndpoint{
			"claude": {Type: agentapi.EndpointAnthropic},
			"gpt":    {Type: agentapi.EndpointOpenAIResponses},
		}
		cfg.Profiles = map[string]Profile{"default": {ModelEndpoints: []string{"claude"}}}
		return cfg
	}
	profile := func(endpoints ...string) Profile { return Profile{ModelEndpoints: endpoints} }
	old := base()
	old.Profiles["named"] = Profile{ModelEndpoints: []string{"claude"}, DisplayName: "Named"}
	next := base()
	next.Endpoints["claude"] = ModelEndpoint{Type: agentapi.EndpointAnthropic, Models: []EndpointModel{{ID: "m2"}}}
	next.Profiles = map[string]Profile{
		"default": {ModelEndpoints: []string{"claude"}, DefaultModel: "claude/m2"},
		"named":   {ModelEndpoints: []string{"claude"}, DisplayName: "Named"},
	}
	require.Empty(t, RuntimeChanges(old, next), "a model or endpoint catalog change keeps the runtimes")

	next.Profiles["default"] = profile("claude", "gpt")
	next.Profiles["named"] = Profile{ModelEndpoints: []string{"claude"}, DisplayName: "Renamed"}
	next.Profiles["extra"] = profile("claude")
	old.Profiles["gone"] = profile("claude")
	require.Equal(t, []string{
		"profile default harnesses",
		"profile gone removed",
		"profile named display_name",
		"profile extra added",
	}, RuntimeChanges(old, next))
}
