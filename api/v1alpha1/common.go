package v1alpha1

// SecretKeySelector selects a Secret key in the referencing resource's
// namespace (for a MulticaRuntimeClass, each MulticaRuntime's namespace).
type SecretKeySelector struct {
	// Name of the Secret.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// Key of the Secret to read. The default depends on the referencing field.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Key string `json:"key,omitempty"`
}

// ConfigMapKeySelector selects a ConfigMap key in the referencing resource's
// namespace.
type ConfigMapKeySelector struct {
	// Name of the ConfigMap.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// Key of the ConfigMap to read. The default depends on the referencing
	// field.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Key string `json:"key,omitempty"`
}

// LocalObjectReference names an object of the kind the referencing field
// documents, in the referencing resource's namespace.
type LocalObjectReference struct {
	// Name of the object.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// HostCredential is one egress credential the gateway injects on requests
// to a host. Git, MCP and agent-binding credentials all use this shape.
type HostCredential struct {
	// Host is the hostname the credential applies to.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Host string `json:"host"`

	// Header the gateway replaces on requests to the host. Default
	// "Authorization".
	// +kubebuilder:validation:MinLength=1
	// +optional
	Header string `json:"header,omitempty"`

	// Prefix written before the credential value. With the default header it
	// defaults to "Bearer " ("Basic " for git); with a custom header it
	// defaults to none.
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// SecretRef overrides the credential Secret, which defaults to the
	// deterministic name the referencing field documents. The key defaults
	// to "token". The Secret lives in the credential namespace.
	// +optional
	SecretRef *SecretKeySelector `json:"secretRef,omitempty"`
}

// Condition types.
const (
	// ConditionReady is the condition every namespaced kind reports.
	ConditionReady = "Ready"
	// ConditionAccepted is the condition a MulticaRuntimeClass reports.
	ConditionAccepted = "Accepted"
)

// Condition reasons. Referenced objects or keys that do not exist are
// *Unavailable; references whose target exists but is not populated yet are
// *Unresolved; ownership or identity clashes are *Conflict.
const (
	ReasonReady    = "Ready"
	ReasonAccepted = "Accepted"
	// ReasonPending reports rendered objects that are not available yet, or
	// a worker that has not registered its runtime yet.
	ReasonPending = "Pending"
	// ReasonRemoteError reports a failed Multica API call.
	ReasonRemoteError = "RemoteError"
	// ReasonInvalidSpec reports a spec the worker would reject at startup or
	// that cannot be rendered.
	ReasonInvalidSpec = "InvalidSpec"
	// ReasonClassUnavailable reports a runtimeClassName whose
	// MulticaRuntimeClass does not exist.
	ReasonClassUnavailable = "ClassUnavailable"
	// ReasonSecretUnavailable reports a referenced Secret or key that does
	// not exist.
	ReasonSecretUnavailable = "SecretUnavailable"
	// ReasonProfileUnavailable reports a referenced MulticaProfile that does
	// not exist.
	ReasonProfileUnavailable = "ProfileUnavailable"
	// ReasonAgentUnavailable reports an agentIDFrom ConfigMap, Secret or key
	// that does not exist.
	ReasonAgentUnavailable = "AgentUnavailable"
	// ReasonAgentUnresolved reports an agentIDFrom key whose value is empty.
	ReasonAgentUnresolved = "AgentUnresolved"
	// ReasonAgentConflict reports a binding for an agent an older binding
	// adopted by the same runtime already binds. The older binding wins.
	ReasonAgentConflict = "AgentConflict"
	// ReasonConfigMapConflict reports a runtimeIDConfigMap that names a
	// ConfigMap the MulticaRuntime does not own.
	ReasonConfigMapConflict = "ConfigMapConflict"
	// ReasonWorkerConflict reports a worker object (Deployment, config
	// Secret, ServiceAccount, Role or RoleBinding) the MulticaRuntime does not
	// manage. If it lost its app.kubernetes.io/managed-by label, re-add it.
	ReasonWorkerConflict = "WorkerConflict"
	// ReasonPolicyUnavailable reports a failed grant in the credential
	// provider's namespace policy (a missing one when the operator does not
	// manage the policy), or a failed provider restart after one.
	ReasonPolicyUnavailable = "PolicyUnavailable"
)

// RuntimeIDConfigMapKey is the runtime ID ConfigMap's data key.
const RuntimeIDConfigMapKey = "runtimeID"

// AgentIDKey is the default agentIDFrom key.
const AgentIDKey = "agentID"

// WorkspaceIDSecretKey is the token Secret key spec.workspaceID falls back
// to.
const WorkspaceIDSecretKey = "workspaceID"
