package kube

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
)

func baseConfig() config.Config {
	var cfg config.Config
	cfg.Multica.ServerURL = "https://multica.example.com"
	cfg.AgentServerPassword = "pw"
	cfg.Profiles = map[string]config.Profile{}
	return cfg
}

func TestActorTaskEnvProviderConfig(t *testing.T) {
	cfg := baseConfig()
	cfg.Profiles["default"] = config.Profile{
		Model:         "litellm/z-ai/glm-5.3-flash",
		ModelProvider: "gw.internal",
	}
	env, warnings, err := ActorTaskEnv(cfg, "default")
	require.NoError(t, err)
	require.Empty(t, warnings)
	require.Equal(t, "pw", env["MULTICA_AGENT_SERVER_PASSWORD"])
	require.Equal(t, "https://multica.example.com", env["MULTICA_SERVER_URL"])
	require.Equal(t, EgressHeaderPlaceholder, env["MULTICA_TOKEN"])

	var content struct {
		Provider map[string]struct {
			NPM     string `json:"npm"`
			Name    string `json:"name"`
			Options struct {
				BaseURL string `json:"baseURL"`
				APIKey  string `json:"apiKey"`
			} `json:"options"`
			Models map[string]map[string]any `json:"models"`
		} `json:"provider"`
	}
	require.NoError(t, json.Unmarshal([]byte(env["OPENCODE_CONFIG_CONTENT"]), &content))
	block := content.Provider["litellm"]
	require.Equal(t, "@ai-sdk/openai-compatible", block.NPM)
	require.Equal(t, "https://gw.internal/v1", block.Options.BaseURL)
	require.Equal(t, EgressHeaderPlaceholder, block.Options.APIKey)
	require.Contains(t, block.Models, "z-ai/glm-5.3-flash")
}

func TestActorTaskEnvMergesProfiles(t *testing.T) {
	cfg := baseConfig()
	cfg.Profiles["a"] = config.Profile{Model: "litellm/model-a", ModelProvider: "gw.internal"}
	cfg.Profiles["b"] = config.Profile{Model: "litellm/model-b", ModelProvider: "gw.internal"}
	env, warnings, err := ActorTaskEnv(cfg, "a")
	require.NoError(t, err)
	require.Empty(t, warnings)

	var content struct {
		Provider map[string]struct {
			Models map[string]map[string]any `json:"models"`
		} `json:"provider"`
	}
	require.NoError(t, json.Unmarshal([]byte(env["OPENCODE_CONFIG_CONTENT"]), &content))
	require.Len(t, content.Provider, 1)
	require.Len(t, content.Provider["litellm"].Models, 2)
}

func TestActorTaskEnvGatewayConflictIsError(t *testing.T) {
	cfg := baseConfig()
	cfg.Profiles["a"] = config.Profile{Model: "litellm/m", ModelProvider: "gw.internal"}
	cfg.Profiles["b"] = config.Profile{Model: "litellm/m", ModelProvider: "other.internal"}
	_, _, err := ActorTaskEnv(cfg, "a")
	require.ErrorContains(t, err, "disagrees with profile")
}

func TestActorTaskEnvBuiltinProvidersAreSkipped(t *testing.T) {
	cfg := baseConfig()
	cfg.Profiles["anthropic"] = config.Profile{Model: "anthropic/claude-sonnet-4-5", ModelProvider: "anthropic"}
	cfg.Profiles["google"] = config.Profile{Model: "google/gemini-2", ModelProvider: "google"}
	env, warnings, err := ActorTaskEnv(cfg, "anthropic")
	require.NoError(t, err)
	require.Empty(t, warnings)
	require.NotContains(t, env, "OPENCODE_CONFIG_CONTENT")
}

func TestActorTaskEnvWarnings(t *testing.T) {
	tests := []struct {
		profile config.Profile
		want    string
	}{
		{config.Profile{Model: "anthropic/claude-sonnet-4-5", ModelProvider: "proxy.internal", ModelAuthHeader: "x-api-key"}, "cannot be projected"},
		{config.Profile{Model: "no-slash", ModelProvider: "gw.internal"}, "not provider/id"},
	}
	for _, tt := range tests {
		cfg := baseConfig()
		cfg.Profiles["p"] = tt.profile
		env, warnings, err := ActorTaskEnv(cfg, "p")
		require.NoError(t, err)
		require.NotContains(t, env, "OPENCODE_CONFIG_CONTENT")
		require.Len(t, warnings, 1)
		require.Contains(t, warnings[0], tt.want)
	}
}

func TestActorTaskEnvHarnessRoutes(t *testing.T) {
	routeKeys := []string{"ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN", "OPENAI_BASE_URL", "OPENCODE_CONFIG_CONTENT"}
	tests := []struct {
		name    string
		profile config.Profile
		want    map[string]string
	}{
		{
			name:    "claude-code custom bearer gateway",
			profile: config.Profile{Harness: config.HarnessClaudeCode, Model: "claude-sonnet-4-5", ModelProvider: "GW.internal"},
			want:    map[string]string{"ANTHROPIC_BASE_URL": "https://gw.internal", "ANTHROPIC_AUTH_TOKEN": EgressHeaderPlaceholder},
		},
		{
			// The gateway injects x-api-key itself; a bearer token would be
			// sent alongside it.
			name:    "claude-code custom x-api-key gateway",
			profile: config.Profile{Harness: config.HarnessClaudeCode, Model: "claude-sonnet-4-5", ModelProvider: "gw.internal", ModelAuthHeader: "x-api-key"},
			want:    map[string]string{"ANTHROPIC_BASE_URL": "https://gw.internal"},
		},
		{
			name:    "claude-code built-in anthropic",
			profile: config.Profile{Harness: config.HarnessClaudeCode, Model: "claude-sonnet-4-5", ModelProvider: "anthropic"},
			want:    map[string]string{},
		},
		{
			name:    "codex custom gateway",
			profile: config.Profile{Harness: config.HarnessCodex, Model: "gpt-5", ModelProvider: "gw.internal"},
			want:    map[string]string{"OPENAI_BASE_URL": "https://gw.internal/v1"},
		},
		{
			name:    "codex built-in openai",
			profile: config.Profile{Harness: config.HarnessCodex, Model: "gpt-5", ModelProvider: "openai"},
			want:    map[string]string{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := baseConfig()
			cfg.Profiles["p"] = tt.profile
			// An OpenCode gateway profile elsewhere in the config must not
			// leak its provider block into a non-OpenCode task.
			cfg.Profiles["oc"] = config.Profile{Harness: config.HarnessOpenCode, Model: "litellm/m", ModelProvider: "oc.internal"}
			env, warnings, err := ActorTaskEnv(cfg, "p")
			require.NoError(t, err)
			require.Empty(t, warnings)
			require.Equal(t, tt.profile.Harness, env["MULTICA_AGENT_HARNESS"])
			require.Equal(t, "pw", env["MULTICA_AGENT_SERVER_PASSWORD"])
			for _, key := range routeKeys {
				want, ok := tt.want[key]
				if !ok {
					require.NotContains(t, env, key)
					continue
				}
				require.Equal(t, want, env[key], key)
			}
		})
	}
}

// OPENCODE_CONFIG_CONTENT merges only OpenCode profiles; a blank harness is
// OpenCode.
func TestActorTaskEnvOpenCodeMergesOnlyOpenCodeProfiles(t *testing.T) {
	cfg := baseConfig()
	cfg.Profiles["oc"] = config.Profile{Model: "litellm/model-a", ModelProvider: "gw.internal"}
	cfg.Profiles["claude"] = config.Profile{Harness: config.HarnessClaudeCode, Model: "litellm/model-b", ModelProvider: "gw.internal"}
	// Would conflict on the litellm gateway if it were merged.
	cfg.Profiles["codex"] = config.Profile{Harness: config.HarnessCodex, Model: "litellm/model-c", ModelProvider: "other.internal"}
	env, warnings, err := ActorTaskEnv(cfg, "oc")
	require.NoError(t, err)
	require.Empty(t, warnings)
	require.Equal(t, config.HarnessOpenCode, env["MULTICA_AGENT_HARNESS"])

	var content struct {
		Provider map[string]struct {
			Models map[string]map[string]any `json:"models"`
		} `json:"provider"`
	}
	require.NoError(t, json.Unmarshal([]byte(env["OPENCODE_CONFIG_CONTENT"]), &content))
	require.Len(t, content.Provider, 1)
	require.Equal(t, []string{"model-a"}, slices.Collect(maps.Keys(content.Provider["litellm"].Models)))
	require.NotContains(t, env, "ANTHROPIC_BASE_URL")
	require.NotContains(t, env, "OPENAI_BASE_URL")
}

func TestActorTaskEnvUnknownProfile(t *testing.T) {
	_, _, err := ActorTaskEnv(baseConfig(), "missing")
	require.ErrorContains(t, err, `unknown profile "missing"`)
}
