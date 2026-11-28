package orchestrator

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
)

// A cold catalog accepts any model of a compatible endpoint.
func TestOfferedModel(t *testing.T) {
	live := testConfig()
	live.Endpoints["claude"] = config.ModelEndpoint{Type: agentapi.EndpointAnthropic}
	live.Endpoints["gpt"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIResponses}
	live.Endpoints["other"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat}
	p := live.Profiles["default"]
	p.ModelEndpoints = []string{"ep-a", "claude", "gpt"}
	live.Profiles["default"] = p
	h := newHarness(t, live)
	orch := h.orchestrator(newRecAX())
	orch.models = fakeCatalog{"ep-a": {{ID: "model-a"}}, "claude": {{ID: "claude-x"}}}

	ok := func(harness, ref string) bool {
		_, err := orch.offeredModel(context.Background(), live, "default", harness, ref)
		return err == nil
	}
	require.True(t, ok(agentapi.HarnessOpenCode, "ep-a/model-a"))
	require.False(t, ok(agentapi.HarnessOpenCode, "ep-a/model-b"), "a known catalog must list the model")
	require.True(t, ok(agentapi.HarnessOpenCode, "gpt/anything"), "a cold catalog accepts any model")
	require.False(t, ok(agentapi.HarnessOpenCode, "other/model-a"), "not one of the profile's endpoints")
	require.True(t, ok(agentapi.HarnessClaudeCode, "claude/claude-x"))
	require.False(t, ok(agentapi.HarnessClaudeCode, "ep-a/model-a"), "an endpoint Claude Code cannot speak")
	require.False(t, ok(agentapi.HarnessCodex, "claude/claude-x"), "an endpoint Codex cannot speak")
	require.True(t, ok(agentapi.HarnessCodex, "gpt/gpt-x"))

	m, err := orch.offeredModel(context.Background(), live, "default", agentapi.HarnessCodex, "gpt/gpt-x")
	require.NoError(t, err)
	require.Equal(t, &agentapi.Endpoint{Name: "gpt", Type: agentapi.EndpointOpenAIResponses, BaseURL: "https://api.openai.com/v1", AuthHeader: "Authorization", Model: "gpt-x"}, m.runEndpoint())
}
