package substrate

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

func templateCfg() config.Config {
	var cfg config.Config
	cfg.Multica.ServerURL = "https://multica.example.com"
	cfg.Substrate.ActorImage = "repo@sha256:" + strings.Repeat("0", 64)
	cfg.Substrate.ActorMemoryMB = 2048
	cfg.Substrate.ActorCPUMillis = 2000
	cfg.Substrate.SnapshotFidelity = "MEMORY"
	cfg.OpenCodeServerPassword = "pw"
	cfg.Profiles = map[string]config.Profile{}
	return cfg
}

func TestActorTemplateSpecVersionedName(t *testing.T) {
	cfg := templateCfg()
	cfg.Profiles["p"] = config.Profile{ActorTemplate: "base", Model: "litellm/m", ModelProvider: "gw.internal"}

	spec, _, err := ActorTemplateSpec(cfg, "base")
	require.NoError(t, err)
	require.Regexp(t, `^base-[0-9a-f]{8}$`, spec.Name)
	require.Equal(t, "pw", spec.Env["OPENCODE_SERVER_PASSWORD"])

	// A different template input selects a different name.
	other := cfg
	other.Substrate.ActorMemoryMB = 4096
	otherSpec, _, err := ActorTemplateSpec(other, "base")
	require.NoError(t, err)
	require.NotEqual(t, spec.Name, otherSpec.Name)

	// A password rotation selects a different name (no template drift).
	rotated := cfg
	rotated.OpenCodeServerPassword = "pw2"
	rotatedSpec, _, err := ActorTemplateSpec(rotated, "base")
	require.NoError(t, err)
	require.NotEqual(t, spec.Name, rotatedSpec.Name)

	// The same inputs produce the same name (setup and orchestrator agree).
	again, _, err := ActorTemplateSpec(cfg, "base")
	require.NoError(t, err)
	require.Equal(t, spec.Name, again.Name)
}

func TestActorTemplateEnvProviderConfig(t *testing.T) {
	cfg := templateCfg()
	cfg.Profiles["default"] = config.Profile{
		ActorTemplate: "base",
		Model:         "litellm/z-ai/glm-5.3-flash",
		ModelProvider: "gw.internal",
	}
	env, warnings, err := ActorTemplateEnv(cfg, "base")
	require.NoError(t, err)
	require.Empty(t, warnings)
	// The Multica CLI contract lands in every template that has a server URL:
	// the URL verbatim, the token as the egress placeholder.
	require.Equal(t, "https://multica.example.com", env["MULTICA_SERVER_URL"])
	require.Equal(t, apiKeyPlaceholder, env["MULTICA_TOKEN"])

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
	require.Equal(t, apiKeyPlaceholder, block.Options.APIKey)
	// The model key is the canonical upstream name (everything after the
	// provider prefix, slashes intact).
	require.Contains(t, block.Models, "z-ai/glm-5.3-flash")
}

func TestActorTemplateEnvMergesProfiles(t *testing.T) {
	cfg := templateCfg()
	// Two profiles share the template and the gateway but expose different
	// models: one merged block carries both model keys.
	cfg.Profiles["a"] = config.Profile{ActorTemplate: "base", Model: "litellm/model-a", ModelProvider: "gw.internal"}
	cfg.Profiles["b"] = config.Profile{ActorTemplate: "base", Model: "litellm/model-b", ModelProvider: "gw.internal"}
	env, warnings, err := ActorTemplateEnv(cfg, "base")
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

func TestActorTemplateEnvFiltersByTemplate(t *testing.T) {
	cfg := templateCfg()
	// Two profiles on different templates using the same provider key with
	// different gateways: each template only merges its own profiles, so
	// neither setup nor the other template's name is affected.
	cfg.Profiles["a"] = config.Profile{ActorTemplate: "tmpl-a", Model: "litellm/m1", ModelProvider: "gw1.internal"}
	cfg.Profiles["b"] = config.Profile{ActorTemplate: "tmpl-b", Model: "litellm/m2", ModelProvider: "gw2.internal"}
	envA, warningsA, err := ActorTemplateEnv(cfg, "tmpl-a")
	require.NoError(t, err)
	require.Empty(t, warningsA)
	envB, warningsB, err := ActorTemplateEnv(cfg, "tmpl-b")
	require.NoError(t, err)
	require.Empty(t, warningsB)
	require.NotContains(t, envB["OPENCODE_CONFIG_CONTENT"], "gw1.internal")

	var contentA struct {
		Provider map[string]struct {
			Options struct {
				BaseURL string `json:"baseURL"`
			} `json:"options"`
		} `json:"provider"`
	}
	require.NoError(t, json.Unmarshal([]byte(envA["OPENCODE_CONFIG_CONTENT"]), &contentA))
	require.Len(t, contentA.Provider, 1)
	require.Equal(t, "https://gw1.internal/v1", contentA.Provider["litellm"].Options.BaseURL)

	// A profile bound to another template does not change this template's
	// name (no fingerprint churn for unrelated profiles).
	specA, _, err := ActorTemplateSpec(cfg, "tmpl-a")
	require.NoError(t, err)
	delete(cfg.Profiles, "b")
	specAAfter, _, err := ActorTemplateSpec(cfg, "tmpl-a")
	require.NoError(t, err)
	require.Equal(t, specA.Name, specAAfter.Name)
}

func TestActorTemplateEnvGatewayConflictIsError(t *testing.T) {
	cfg := templateCfg()
	cfg.Profiles["a"] = config.Profile{ActorTemplate: "base", Model: "litellm/m", ModelProvider: "gw.internal"}
	cfg.Profiles["b"] = config.Profile{ActorTemplate: "base", Model: "litellm/m", ModelProvider: "other.internal"}
	_, _, err := ActorTemplateEnv(cfg, "base")
	require.ErrorContains(t, err, "disagrees with profile")
}

func TestActorTemplateEnvBuiltinProvidersAreSkipped(t *testing.T) {
	cfg := templateCfg()
	cfg.Profiles["anthropic"] = config.Profile{ActorTemplate: "base", Model: "anthropic/claude-sonnet-4-5", ModelProvider: "anthropic"}
	cfg.Profiles["google"] = config.Profile{ActorTemplate: "base", Model: "google/gemini-2", ModelProvider: "google"}
	env, warnings, err := ActorTemplateEnv(cfg, "base")
	require.NoError(t, err)
	require.Empty(t, warnings)
	require.NotContains(t, env, "OPENCODE_CONFIG_CONTENT")
}

func TestActorTemplateEnvCustomAnthropicWarns(t *testing.T) {
	cfg := templateCfg()
	cfg.Profiles["p"] = config.Profile{
		ActorTemplate:   "base",
		Model:           "anthropic/claude-sonnet-4-5",
		ModelProvider:   "proxy.internal",
		ModelAuthHeader: "x-api-key",
	}
	env, warnings, err := ActorTemplateEnv(cfg, "base")
	require.NoError(t, err)
	require.NotContains(t, env, "OPENCODE_CONFIG_CONTENT")
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0], "cannot be projected")
}

func TestActorTemplateEnvInvalidModelRefWarns(t *testing.T) {
	cfg := templateCfg()
	cfg.Profiles["p"] = config.Profile{ActorTemplate: "base", Model: "no-slash", ModelProvider: "gw.internal"}
	_, warnings, err := ActorTemplateEnv(cfg, "base")
	require.NoError(t, err)
	require.Len(t, warnings, 1)
	require.Contains(t, warnings[0], "not provider/id")
}

func TestSplitModelRef(t *testing.T) {
	provider, model, err := splitModelRef("litellm/z-ai/glm-5.3-flash")
	require.NoError(t, err)
	require.Equal(t, "litellm", provider)
	require.Equal(t, "z-ai/glm-5.3-flash", model)

	provider, model, err = splitModelRef("litellm/m#fast")
	require.NoError(t, err)
	require.Equal(t, "litellm", provider)
	require.Equal(t, "m", model)

	_, _, err = splitModelRef("noslash")
	require.Error(t, err)
	_, _, err = splitModelRef("/model")
	require.Error(t, err)
	_, _, err = splitModelRef("p/")
	require.Error(t, err)
}
