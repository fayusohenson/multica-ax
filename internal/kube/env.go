package kube

import (
	"encoding/json"
	"fmt"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
)

// EgressHeaderPlaceholder is the value written into actor-visible config
// wherever the egress gateway injects the real credential in flight, so actor
// workspaces never hold credential material.
const EgressHeaderPlaceholder = "placeholder-injected-at-egress"

// ActorTaskEnv builds an AX Task's spec.env for a profile: the agent server's
// password and harness, the Multica CLI server URL and placeholder token, and
// the harness's model route. The warnings describe profiles that could not
// contribute a model route. No credential other than the agent server
// password ever enters the env; the gateway replaces the placeholders.
func ActorTaskEnv(cfg config.Config, profileName string) (map[string]string, []string, error) {
	p, ok := cfg.Profiles[profileName]
	if !ok {
		return nil, nil, fmt.Errorf("kube: unknown profile %q", profileName)
	}
	harness := p.EffectiveHarness()
	env := map[string]string{"MULTICA_AGENT_HARNESS": harness}
	if cfg.AgentServerPassword != "" {
		env[agentapi.PasswordEnv] = cfg.AgentServerPassword
	}
	if cfg.Multica.ServerURL != "" {
		env["MULTICA_SERVER_URL"] = cfg.Multica.ServerURL
		env["MULTICA_TOKEN"] = EgressHeaderPlaceholder
	}

	host := p.CustomModelHost()
	switch harness {
	case config.HarnessClaudeCode:
		if host != "" {
			env["ANTHROPIC_BASE_URL"] = "https://" + host
			// With x-api-key the image's placeholder ANTHROPIC_API_KEY is the
			// header the gateway replaces; otherwise send a bearer token.
			if p.ModelAuthFamily() == "" {
				env["ANTHROPIC_AUTH_TOKEN"] = EgressHeaderPlaceholder
			}
		}
		return env, nil, nil
	case config.HarnessCodex:
		if host != "" {
			env["OPENAI_BASE_URL"] = config.OpenAICompatibleBaseURL(host)
		}
		return env, nil, nil
	}

	content, warnings, err := openCodeConfigContent(cfg)
	if err != nil {
		return nil, nil, err
	}
	if content != "" {
		env["OPENCODE_CONFIG_CONTENT"] = content
	}
	return env, warnings, nil
}

// openCodeConfigContent is the OpenCode provider config for every custom
// gateway an OpenCode profile names, or "" when there is none.
func openCodeConfigContent(cfg config.Config) (string, []string, error) {
	gateways, warnings, err := cfg.OpenCodeGateways()
	if err != nil {
		return "", nil, err
	}
	if len(gateways) == 0 {
		return "", warnings, nil
	}
	providers := make(map[string]openCodeProviderConfig, len(gateways))
	for key, gw := range gateways {
		models := make(map[string]map[string]any, len(gw.Models))
		for _, model := range gw.Models {
			models[model] = map[string]any{}
		}
		providers[key] = openCodeProviderConfig{
			NPM:     "@ai-sdk/openai-compatible",
			Name:    key,
			Options: openCodeProviderOptions{BaseURL: gw.BaseURL, APIKey: EgressHeaderPlaceholder},
			Models:  models,
		}
	}
	encoded, err := json.Marshal(map[string]any{"provider": providers})
	if err != nil {
		return "", nil, fmt.Errorf("kube: encode OpenCode provider config: %w", err)
	}
	return string(encoded), warnings, nil
}

type openCodeProviderConfig struct {
	NPM     string                    `json:"npm"`
	Name    string                    `json:"name,omitempty"`
	Options openCodeProviderOptions   `json:"options"`
	Models  map[string]map[string]any `json:"models"`
}

type openCodeProviderOptions struct {
	BaseURL string `json:"baseURL"`
	APIKey  string `json:"apiKey"`
}
