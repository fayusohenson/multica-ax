package v1alpha1

import (
	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaAXProfileSpec is a worker provider profile, rendered into the worker
// config under provider_profiles.<name>. Each profile is one Multica host
// with a runtime per harness.
type MulticaAXProfileSpec struct {
	// BridgeRef names the MulticaAXBridge in this namespace that serves the
	// profile.
	// +kubebuilder:validation:Required
	BridgeRef LocalObjectReference `json:"bridgeRef"`

	// DisplayName titles the profile's Multica host (display_name). Default
	// the profile name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=100
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// ModelEndpoints names the MulticaAXModelEndpoints in this namespace the
	// profile's runs may use (model_endpoints). Two may share a host only
	// with the same auth header, prefix and Secret.
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=name
	ModelEndpoints []LocalObjectReference `json:"modelEndpoints"`

	// Harnesses allowlists the harnesses the profile registers a runtime for
	// (harnesses). Empty means every harness its endpoints support.
	// +listType=set
	// +optional
	Harnesses []Harness `json:"harnesses,omitempty"`

	// TaskImage overrides the class's task image for this profile
	// (task_image). It must carry the agent servers of the profile's
	// harnesses and be digest-pinned (repository@sha256:<64 lowercase hex>).
	// +kubebuilder:validation:MinLength=1
	// +optional
	TaskImage string `json:"taskImage,omitempty"`

	// DefaultModel ("<endpoint>/<model>") is the default model of every
	// harness that may use the endpoint (default_model).
	// +kubebuilder:validation:MinLength=1
	// +optional
	DefaultModel string `json:"defaultModel,omitempty"`

	// DefaultModels overrides defaultModel per harness (default_models).
	// +kubebuilder:validation:XValidation:rule="self.all(k, k in ['OpenCode', 'ClaudeCode', 'Codex'])",message="keys must be OpenCode, ClaudeCode or Codex"
	// +optional
	DefaultModels map[Harness]string `json:"defaultModels,omitempty"`

	// AgentConfig holds a harness-native config fragment per harness, applied
	// every run (agent_config). Codex supports none.
	// +optional
	AgentConfig *AgentConfig `json:"agentConfig,omitempty"`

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

	// MCPShareModelHost lets MCP traffic to any referenced model endpoint's
	// host ride that endpoint's egress rule (mcp_share_model_host).
	// +optional
	MCPShareModelHost bool `json:"mcpShareModelHost,omitempty"`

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

// AgentConfig is a harness-native config fragment per harness.
type AgentConfig struct {
	// OpenCode holds top-level OpenCode config keys merged into
	// opencode.json; "mcp" and "skills" are rejected.
	// +kubebuilder:validation:Type=object
	// +optional
	OpenCode *apiextensions.JSON `json:"openCode,omitempty"`

	// ClaudeCode is passed to Claude Code as --settings.
	// +kubebuilder:validation:Type=object
	// +optional
	ClaudeCode *apiextensions.JSON `json:"claudeCode,omitempty"`
}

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

// MulticaAXProfileStatus reports whether the bridge accepts the profile and
// its runtimes.
type MulticaAXProfileStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Accepted condition. Checks that depend on the
	// bridge's other profiles are reported on the MulticaAXBridge.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Bridge is the MulticaAXBridge spec.bridgeRef names.
	// +optional
	Bridge string `json:"bridge,omitempty"`

	// Runtimes are the profile's registered runtimes, one per harness.
	// +optional
	// +listType=map
	// +listMapKey=harness
	Runtimes []ProfileRuntime `json:"runtimes,omitempty"`
}

// ProfileRuntime is a Multica runtime of a profile.
type ProfileRuntime struct {
	// Harness is the runtime's harness.
	Harness Harness `json:"harness"`

	// RuntimeID is the Multica runtime ID.
	RuntimeID string `json:"runtimeID"`

	// Provider is the runtime's Multica provider type.
	Provider string `json:"provider"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=multica,shortName=maxp
// +kubebuilder:printcolumn:name="Bridge",type="string",JSONPath=".spec.bridgeRef.name"
// +kubebuilder:printcolumn:name="Harnesses",type="string",JSONPath=".spec.harnesses",priority=1
// +kubebuilder:printcolumn:name="Accepted",type="string",JSONPath=".status.conditions[?(@.type=='Accepted')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Accepted')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaAXProfile is one Multica host of a MulticaAXBridge: the models,
// toolchain and egress its runs get, with a runtime per harness. It holds no
// secrets; credentials live in Secrets referenced by name.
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
