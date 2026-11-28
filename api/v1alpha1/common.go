package v1alpha1

// SecretKeySelector selects a Secret key in the referencing resource's
// namespace (for a MulticaAXBridgeClass, each MulticaAXBridge's namespace).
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

// NamespacedObjectReference names an object and its namespace.
type NamespacedObjectReference struct {
	// Namespace of the object.
	Namespace string `json:"namespace"`

	// Name of the object.
	Name string `json:"name"`
}

// HostCredential is one egress credential the gateway injects on requests
// to a host. Git, MCP and agent credentials all use this shape.
type HostCredential struct {
	// Host is the lowercase hostname the credential applies to.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Host string `json:"host"`

	// Header the gateway replaces on requests to the host. Default
	// "Authorization".
	// +kubebuilder:validation:MinLength=1
	// +optional
	Header string `json:"header,omitempty"`

	// Prefix written before the credential value; "" sends the raw value.
	// Default "Bearer " ("Basic " for git) on Authorization, none otherwise.
	// +optional
	Prefix *string `json:"prefix,omitempty"`

	// SecretRef overrides the credential Secret, which defaults to the
	// deterministic name the referencing field documents. The key defaults
	// to "token". The Secret lives in the credential namespace.
	// +optional
	SecretRef *SecretKeySelector `json:"secretRef,omitempty"`
}

// Condition types.
const (
	// ConditionReady is the condition MulticaAXBridges and
	// MulticaAXAgentCredentials report.
	ConditionReady = "Ready"
	// ConditionAccepted is the condition a MulticaAXBridgeClass,
	// MulticaAXProfile or MulticaAXModelEndpoint reports.
	ConditionAccepted = "Accepted"
	// ConditionGitCredentials is informational on a MulticaAXProfile: whether
	// each existing default-named git Secret is usable. A host without one
	// clones anonymously and is not reported; it never affects Accepted.
	ConditionGitCredentials = "GitCredentials"
	// ReasonConfigured is GitCredentials True.
	ReasonConfigured = "Configured"
	// ReasonPlaceholder is GitCredentials False: an existing Secret lacks the
	// key or holds an empty or placeholder value.
	ReasonPlaceholder = "Placeholder"
)

// Condition reasons. Referenced objects or keys that do not exist are
// *Unavailable; references whose target exists but is not populated yet are
// *Unresolved; ownership or identity clashes are *Conflict.
const (
	ReasonReady    = "Ready"
	ReasonAccepted = "Accepted"
	// ReasonPending reports rendered objects that are not available yet, or
	// a worker that has not registered its runtimes yet.
	ReasonPending = "Pending"
	// ReasonRemoteError reports a failed Multica API call.
	ReasonRemoteError = "RemoteError"
	// ReasonInvalidSpec reports a spec the worker would reject at startup or
	// that cannot be rendered.
	ReasonInvalidSpec = "InvalidSpec"
	// ReasonClassUnavailable reports a bridgeClassName whose
	// MulticaAXBridgeClass does not exist.
	ReasonClassUnavailable = "ClassUnavailable"
	// ReasonSecretUnavailable reports a referenced Secret or key that does
	// not exist.
	ReasonSecretUnavailable = "SecretUnavailable"
	// ReasonEndpointUnavailable reports a spec.modelEndpoints entry whose
	// MulticaAXModelEndpoint does not exist.
	ReasonEndpointUnavailable = "EndpointUnavailable"
	// ReasonBridgeUnavailable reports a spec.bridgeRef whose MulticaAXBridge
	// does not exist.
	ReasonBridgeUnavailable = "BridgeUnavailable"
	// ReasonSecretNotAllowed reports a Secret in another namespace whose
	// allowed-namespaces or allowed-hosts annotation does not admit the use.
	ReasonSecretNotAllowed = "SecretNotAllowed"
	// ReasonNoProfiles reports a bridge no Accepted MulticaAXProfile names;
	// its worker is deleted.
	ReasonNoProfiles = "NoProfiles"
	// ReasonAgentUnavailable reports an agentIDFrom ConfigMap or key, or an
	// agentRef MulticaAgent, that does not exist.
	ReasonAgentUnavailable = "AgentUnavailable"
	// ReasonAgentUnresolved reports an agentIDFrom key whose value is empty,
	// or an agentRef MulticaAgent without status.agentID.
	ReasonAgentUnresolved = "AgentUnresolved"
	// ReasonAgentConflict reports credentials for an agent that older
	// credentials in the namespace already cover. The older ones win.
	ReasonAgentConflict = "AgentConflict"
	// ReasonConfigMapConflict reports a runtimeIDsConfigMap that names a
	// ConfigMap the MulticaAXBridge does not own.
	ReasonConfigMapConflict = "ConfigMapConflict"
	// ReasonWorkerConflict reports a worker object (Deployment, config
	// Secret, ServiceAccount, Role or RoleBinding) or MulticaRuntime the
	// MulticaAXBridge does not manage, or a recorded worker whose labels are
	// missing. If it lost its labels, re-add them.
	ReasonWorkerConflict = "WorkerConflict"
	// ReasonMulticaOperatorMissing reports a multica-operator.dev kind the
	// bridge needs whose CRD is not installed.
	ReasonMulticaOperatorMissing = "MulticaOperatorMissing"
	// ReasonTokenUnavailable reports a managed.tokenRef MulticaToken, or the
	// MulticaServiceAccount or MulticaServer it uses, that does not exist.
	ReasonTokenUnavailable = "TokenUnavailable"
	// ReasonTokenUnresolved reports a MulticaToken whose server has no
	// status.publicURL yet.
	ReasonTokenUnresolved = "TokenUnresolved"
	// ReasonBridgeNamespaceNotAllowed reports a bridge whose namespace the
	// class's allowedBridgeNamespaces does not select. Its worker is deleted.
	ReasonBridgeNamespaceNotAllowed = "BridgeNamespaceNotAllowed"
	// ReasonWorkerNamespaceMissing reports a class workerNamespace that does
	// not exist.
	ReasonWorkerNamespaceMissing = "WorkerNamespaceMissing"
	// ReasonPolicyUnavailable reports a failed grant in the credential
	// provider's namespace policy (a missing one when the operator does not
	// manage the policy), or a failed provider restart after one.
	ReasonPolicyUnavailable = "PolicyUnavailable"
)

// AgentIDKey is the default agentIDFrom key.
const AgentIDKey = "agentID"

// WorkspaceIDSecretKey is the token Secret key standalone.workspaceID falls
// back to, and the key a MulticaToken writes the workspace ID to.
const WorkspaceIDSecretKey = "workspaceID"
