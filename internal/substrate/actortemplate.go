package substrate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

// This file assembles the shared ActorTemplate for a profile set: the
// template-level environment and the versioned template name.
//
// Templates are immutable on ateapi, so every template input (image, limits,
// fidelity and the environment) is hashed into the template name: a config
// change selects a fresh template instead of colliding with a drifted one.
// The journal fingerprint hashes the profile (including the resolved template
// name), so existing actors under the old template are recreated on the new
// one at their next run.

// apiKeyPlaceholder is the provider-config API key value. OpenCode requires a
// key so it sends an Authorization header; the egress gateway replaces the
// header in flight, so the placeholder value is never sent upstream with a
// meaningful content.
const apiKeyPlaceholder = "placeholder-injected-at-egress"

// EgressHeaderPlaceholder is the header value written into actor-visible
// config wherever the egress gateway will inject a credential in flight (the
// gateway discards the value it receives and forwards the credential
// instead). Actor workspaces carry only this placeholder — never credential
// material.
const EgressHeaderPlaceholder = apiKeyPlaceholder

// MCPAuthHeader returns the credential-replacement header and value prefix
// for one operator MCP credential. An empty Header defaults to
// "Authorization" with the "Bearer " prefix; a set Header without Prefix
// sends the credential value unprefixed.
func MCPAuthHeader(cred config.MCPCredential) (header, prefix string) {
	header, prefix = cred.Header, cred.Prefix
	if header == "" {
		header = "Authorization"
		if prefix == "" {
			prefix = "Bearer "
		}
	}
	return header, prefix
}

// modelBasePath is appended to the custom model-provider host. Every
// openai-compatible gateway this mechanism targets serves the API under /v1.
const modelBasePath = "/v1"

// ActorTemplateEnv builds the template-level environment for one base
// template: the shared OpenCode Basic-auth password and the merged OpenCode
// provider config (OPENCODE_CONFIG_CONTENT) of every profile that shares the
// template. Profiles bound to other templates are skipped: one template's
// inputs must not leak into another template's environment, or a profile's
// model edit would change unrelated templates' names (and fingerprint) and
// two templates on the same provider key could disagree into a hard error.
// Profiles for built-in providers (no custom model host) contribute nothing:
// the actor image already carries their placeholder credential env. Warnings
// describe inputs that could not contribute a provider block.
func ActorTemplateEnv(cfg config.Config, baseTemplate string) (map[string]string, []string, error) {
	env := map[string]string{}
	if cfg.OpenCodeServerPassword != "" {
		env["OPENCODE_SERVER_PASSWORD"] = cfg.OpenCodeServerPassword
	}
	// The Multica CLI reads these. The server URL is deployment config; the
	// token is the same placeholder pattern as the model-provider apiKey:
	// the CLI sends it as its Authorization header and the egress gateway
	// replaces the header in flight with the run's task-scoped credential,
	// so no real token ever enters the sandbox. The task token authorizes
	// issue comments, issue updates and attachment downloads.
	if cfg.Multica.ServerURL != "" {
		env["MULTICA_SERVER_URL"] = cfg.Multica.ServerURL
		env["MULTICA_TOKEN"] = apiKeyPlaceholder
	}

	// One provider block per OpenCode provider key; a key shared by profiles
	// must agree on its gateway or the config would be ambiguous.
	type entry struct {
		baseURL string
		models  map[string]struct{}
	}
	blocks := map[string]*entry{}
	blockProfile := map[string]string{}
	var warnings []string
	for _, name := range slices.Sorted(maps.Keys(cfg.Profiles)) {
		p := cfg.Profiles[name]
		if strings.TrimSpace(p.ActorTemplate) != baseTemplate {
			continue
		}
		host := strings.ToLower(strings.TrimSpace(p.ModelProvider))
		if !strings.Contains(host, ".") {
			// Built-in vendors keep the image's placeholder env; unknown
			// vendors without a host already fail setup's egress check.
			continue
		}
		if family := modelAuthFamily(p); family != "" {
			warnings = append(warnings, fmt.Sprintf(
				"profile %q: custom %s host %q cannot be projected into the OpenCode provider config; "+
					"the model route needs a built-in host or an openai-compatible gateway", name, family, host))
			continue
		}
		providerKey, modelKey, err := splitModelRef(p.Model)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("profile %q: %v", name, err))
			continue
		}
		baseURL := "https://" + host + modelBasePath
		if block, ok := blocks[providerKey]; ok {
			if block.baseURL != baseURL {
				return nil, nil, fmt.Errorf(
					"profile %q disagrees with profile %q on gateway for OpenCode provider %q: %s vs %s",
					name, blockProfile[providerKey], providerKey, block.baseURL, baseURL)
			}
			block.models[modelKey] = struct{}{}
			continue
		}
		blocks[providerKey] = &entry{baseURL: baseURL, models: map[string]struct{}{modelKey: {}}}
		blockProfile[providerKey] = name
	}
	if len(blocks) > 0 {
		content := map[string]map[string]*openCodeProviderConfig{"provider": {}}
		for key, block := range blocks {
			models := map[string]map[string]any{}
			for modelKey := range block.models {
				models[modelKey] = map[string]any{}
			}
			content["provider"][key] = &openCodeProviderConfig{
				NPM:     "@ai-sdk/openai-compatible",
				Name:    key,
				Options: openCodeProviderOptions{BaseURL: block.baseURL, APIKey: apiKeyPlaceholder},
				Models:  models,
			}
		}
		encoded, err := json.Marshal(content)
		if err != nil {
			return nil, nil, fmt.Errorf("substrate: encode OpenCode provider config: %w", err)
		}
		env["OPENCODE_CONFIG_CONTENT"] = string(encoded)
	}
	return env, warnings, nil
}

// modelAuthFamily reports the provider's dedicated auth-header family, or ""
// for the default Authorization/Bearer convention (openai-compatible).
func modelAuthFamily(p config.Profile) string {
	header, _ := ModelAuthHeader(p)
	switch header {
	case "x-api-key":
		return "anthropic"
	case "x-goog-api-key":
		return "google"
	default:
		return ""
	}
}

// splitModelRef splits an OpenCode model reference into its provider key and
// canonical model id (variant stripped): the config block key and the models
// map key. The ref grammar is provider/id[#variant] with the split on the
// FIRST slash, so ids containing slashes stay intact.
func splitModelRef(model string) (providerKey, modelKey string, err error) {
	slash := strings.Index(model, "/")
	if slash <= 0 {
		return "", "", fmt.Errorf("model reference %q is not provider/id[#variant]", model)
	}
	providerKey, rest := model[:slash], model[slash+1:]
	modelKey, _, _ = strings.Cut(rest, "#")
	if modelKey == "" || strings.Contains(providerKey, "#") {
		return "", "", fmt.Errorf("model reference %q is not provider/id[#variant]", model)
	}
	return providerKey, modelKey, nil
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

// ActorTemplateSpec assembles the TemplateSpec for one base template name and
// stamps the version suffix (a hash of every template input) into the name.
// Setup ensures the resulting template; the orchestrator resolves the same
// name for actor creation, so both sides always agree without sharing state.
func ActorTemplateSpec(cfg config.Config, baseTemplate string) (TemplateSpec, []string, error) {
	env, warnings, err := ActorTemplateEnv(cfg, baseTemplate)
	if err != nil {
		return TemplateSpec{}, nil, fmt.Errorf("substrate: template %q env: %w", baseTemplate, err)
	}
	spec := TemplateSpec{
		Name:             baseTemplate,
		Image:            cfg.Substrate.ActorImage,
		MemoryMB:         cfg.Substrate.ActorMemoryMB,
		CPUMillis:        cfg.Substrate.ActorCPUMillis,
		SnapshotFidelity: cfg.Substrate.SnapshotFidelity,
		MountTrustBundle: true,
		Env:              env,
	}
	spec.Name = versionedTemplateName(baseTemplate, spec)
	return spec, warnings, nil
}

// templateNameHashLen is the hex suffix length. Eight characters (32 bits of
// collision safety) matches SanitizeSecretName's convention.
const templateNameHashLen = 8

// versionedTemplateName hashes every template input into an 8-hex suffix.
// The env map is hashed in sorted key order so the name is deterministic.
func versionedTemplateName(base string, spec TemplateSpec) string {
	h := sha256.New()
	write := h.Write
	_, _ = write([]byte(base))
	_, _ = write([]byte{0})
	_, _ = write([]byte(spec.Image))
	_, _ = write([]byte{0})
	_, _ = write([]byte(strings.Join(spec.Command, "\x00")))
	_, _ = write([]byte{0})
	for _, arg := range spec.Args {
		_, _ = write([]byte(arg))
		_, _ = write([]byte{0})
	}
	_, _ = write([]byte{0})
	for _, key := range slices.Sorted(maps.Keys(spec.Env)) {
		_, _ = write([]byte(key))
		_, _ = write([]byte{0})
		_, _ = write([]byte(spec.Env[key]))
		_, _ = write([]byte{0})
	}
	_, _ = write([]byte(fmt.Sprintf("%d|%d|%s|%t", spec.MemoryMB, spec.CPUMillis,
		strings.ToUpper(strings.TrimSpace(spec.SnapshotFidelity)), spec.MountTrustBundle)))
	sum := h.Sum(nil)
	return base + "-" + hex.EncodeToString(sum)[:templateNameHashLen]
}
