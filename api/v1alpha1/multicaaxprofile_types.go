package v1alpha1

import (
	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaAXProfileSpec is a worker provider profile, rendered into the worker
// config under provider_profiles.<name>. The bridge registers one Multica
// runtime per profile.
type MulticaAXProfileSpec struct {
	// Harness selects the agent CLI the profile's tasks run (harness).
	// Claude Code needs an Anthropic or Anthropic-compatible modelProvider;
	// Codex needs an OpenAI or OpenAI-compatible one with bearer auth and no
	// agentConfig.
	// +kubebuilder:default=OpenCode
	// +optional
	Harness Harness `json:"harness,omitempty"`

	// RuntimeName is the display name of the profile's Multica runtime
	// (runtime_name). Default "<harness> (AX, <profile>)".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=100
	// +optional
	RuntimeName string `json:"runtimeName,omitempty"`

	// TaskImage overrides the class's task image for this profile
	// (task_image). It must carry the harness's agent server. AX accepts
	// only digest-pinned references (repository@sha256:<64 lowercase hex>);
	// the operator reports anything else as InvalidSpec.
	// +kubebuilder:validation:MinLength=1
	// +optional
	TaskImage string `json:"taskImage,omitempty"`

	// Model is the model reference every run of this profile uses, e.g.
	// "anthropic/claude-sonnet-4" ("provider/model[#variant]"). Harnesses
	// other than OpenCode use the part after the slash.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Model string `json:"model"`

	// ModelProvider selects the model egress rule (model_provider): a
	// provider family ("anthropic", "google", "openai", "openrouter",
	// "mistral", or "<family>-..." variants) or a bare gateway hostname. The
	// model key lives in Secret multica-<profile>-model, key "api-key".
	// +kubebuilder:validation:MinLength=1
	// +optional
	ModelProvider string `json:"modelProvider,omitempty"`

	// ModelAuthHeader overrides the egress credential header for the model
	// provider (model_auth_header). Empty means the provider default
	// ("Authorization"; Anthropic "x-api-key", Google "x-goog-api-key").
	// +kubebuilder:validation:MinLength=1
	// +optional
	ModelAuthHeader string `json:"modelAuthHeader,omitempty"`

	// ModelAuthPrefix overrides the credential value prefix
	// (model_auth_prefix). Empty means "Bearer " (no prefix for the
	// dedicated-header providers).
	// +optional
	ModelAuthPrefix string `json:"modelAuthPrefix,omitempty"`

	// Agents restricts this profile to the named OpenCode agents (agents).
	// Empty means every OpenCode agent. OpenCode harness only.
	// +listType=set
	// +optional
	Agents []string `json:"agents,omitempty"`

	// GitCredentials are the git hosts runs reach with credentials
	// (git_hosts); unset means github.com and api.github.com, empty means
	// none. The Secret defaults to multica-<profile>-git-<host>, key "token",
	// holding base64("<username>:<pat>"); without it the host is anonymous.
	// +listType=map
	// +listMapKey=host
	// +optional
	GitCredentials []HostCredential `json:"gitCredentials,omitempty"`

	// MCPHosts allowlists remote MCP server hosts agents may configure
	// (mcp_hosts); each host gets a pass-through egress rule per actor.
	// +listType=set
	// +optional
	MCPHosts []string `json:"mcpHosts,omitempty"`

	// MCPLocal opts in to agent-configured local (command) MCP servers
	// running in the actor sandbox (mcp_local). Off by default: a local
	// server executes arbitrary commands.
	// +optional
	MCPLocal bool `json:"mcpLocal,omitempty"`

	// MCPServers declares operator-owned remote MCP servers for this profile
	// (mcp_servers). Keys are server names; each host is implicitly
	// allowlisted. On a name collision with an agent-configured server the
	// operator entry wins.
	// +mapType=granular
	// +optional
	MCPServers map[string]MCPServerSpec `json:"mcpServers,omitempty"`

	// MCPCredentials declares gateway-injected credentials for MCP hosts
	// (mcp_auth). The Secret defaults to multica-<profile>-mcp-<host>, key
	// "token".
	// +listType=map
	// +listMapKey=host
	// +optional
	MCPCredentials []HostCredential `json:"mcpCredentials,omitempty"`

	// MCPShareModelHost routes MCP traffic to the model provider's host over
	// the model provider's egress rule (mcp_share_model_host).
	// +optional
	MCPShareModelHost bool `json:"mcpShareModelHost,omitempty"`

	// AgentConfig is a harness-native config fragment applied every run
	// (agent_config): top-level OpenCode config keys ("mcp" and "skills" are
	// rejected), or --settings for Claude Code. Codex does not support it.
	// +kubebuilder:validation:Type=object
	// +optional
	AgentConfig *apiextensions.JSON `json:"agentConfig,omitempty"`

	// WebTools is Builtin (the harness's own fetch and, where offered, search
	// tools) or Off, e.g. when MCP servers provide them (web_tools).
	// +kubebuilder:default=Builtin
	// +optional
	WebTools WebTools `json:"webTools,omitempty"`

	// Debug sets spec.debug on the profile's tasks (debug), so cluster admins
	// with `ax ssh` access can open a shell in the sandbox.
	// +optional
	Debug bool `json:"debug,omitempty"`

	// NetworkProfile is the allow-only pass-through egress preset
	// (network_profile): Developer (package registries, OS repositories,
	// GitHub content and mise's version host) or Locked (credential rules
	// only).
	// +kubebuilder:default=Developer
	// +optional
	NetworkProfile NetworkProfile `json:"networkProfile,omitempty"`

	// AllowedHosts adds pass-through hosts on top of the preset
	// (allowed_hosts). They never shadow a credentialed rule.
	// +listType=set
	// +optional
	AllowedHosts []string `json:"allowedHosts,omitempty"`

	// BlockedHosts carves hosts out of the preset and out of allowedHosts
	// (blocked_hosts). It never suppresses a credentialed rule and must not
	// overlap allowedHosts.
	// +listType=set
	// +optional
	BlockedHosts []string `json:"blockedHosts,omitempty"`

	// ExtraGatewayRules are raw egress rules (extra_gateway_rules), each one
	// substrate.ateapi.v1.EgressRule object (a Gateway's spec.egress entry).
	// Rules that collide with a credentialed host are rejected.
	// +optional
	ExtraGatewayRules []apiextensions.JSON `json:"extraGatewayRules,omitempty"`
}

// Harness is an agent CLI.
// +kubebuilder:validation:Enum=OpenCode;ClaudeCode;Codex
type Harness string

// Harnesses.
const (
	HarnessOpenCode   Harness = "OpenCode"
	HarnessClaudeCode Harness = "ClaudeCode"
	HarnessCodex      Harness = "Codex"
)

// NetworkProfile is a pass-through egress preset.
// +kubebuilder:validation:Enum=Developer;Locked
type NetworkProfile string

// Network profiles.
const (
	NetworkProfileDeveloper NetworkProfile = "Developer"
	NetworkProfileLocked    NetworkProfile = "Locked"
)

// WebTools selects the harness's built-in web tools.
// +kubebuilder:validation:Enum=Builtin;Off
type WebTools string

// Web tools settings.
const (
	WebToolsBuiltin WebTools = "Builtin"
	WebToolsOff     WebTools = "Off"
)

// MCPServerSpec is one operator-owned remote MCP server.
type MCPServerSpec struct {
	// URL of the MCP server. https only.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^https://[^\s]+$`
	URL string `json:"url"`
}

// MulticaAXProfileStatus reports whether the profile is usable and who uses it.
type MulticaAXProfileStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Ready condition: False with InvalidSpec when the
	// worker's config loader rejects the profile on its own. Checks that
	// depend on a bridge (e.g. host collisions with its Multica server) are
	// reported on the MulticaAXBridge.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Bridges are the MulticaAXBridges that list this profile in
	// spec.profiles.
	// +optional
	// +listType=set
	Bridges []string `json:"bridges,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=multica,shortName=maxp
// +kubebuilder:printcolumn:name="Harness",type="string",JSONPath=".spec.harness"
// +kubebuilder:printcolumn:name="Model",type="string",JSONPath=".spec.model"
// +kubebuilder:printcolumn:name="Provider",type="string",JSONPath=".spec.modelProvider"
// +kubebuilder:printcolumn:name="Bridges",type="string",JSONPath=".status.bridges",priority=1
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaAXProfile is a reusable model, toolchain and egress configuration
// that MulticaAXBridges list in spec.profiles. It holds no secrets;
// credentials live in Secrets referenced by name.
type MulticaAXProfile struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaAXProfileSpec   `json:"spec,omitempty"`
	Status MulticaAXProfileStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaAXProfileList is a list of MulticaAXProfile objects.
type MulticaAXProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaAXProfile `json:"items"`
}
