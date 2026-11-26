package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaAXBridgeSpec is the desired state of one workspace's bridge. The
// install settings come from the MulticaAXBridgeClass it names.
// +kubebuilder:validation:XValidation:rule="has(self.standalone) != has(self.managed)",message="exactly one of standalone and managed must be set"
type MulticaAXBridgeSpec struct {
	// BridgeClassName names the cluster-scoped MulticaAXBridgeClass whose
	// install settings (AX, atenet, tasks, worker image, journal) the worker
	// uses.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	BridgeClassName string `json:"bridgeClassName"`

	// Standalone connects with a Multica token Secret; the operator finds
	// the registered runtimes and sets their visibility through the Multica
	// API.
	// +optional
	Standalone *StandaloneConnection `json:"standalone,omitempty"`

	// Managed connects with a multica-operator.dev MulticaToken; the operator
	// declares a multica-operator.dev MulticaRuntime per registered runtime
	// and never calls the Multica API itself.
	// +optional
	Managed *ManagedConnection `json:"managed,omitempty"`

	// AgentServerPasswordSecretRef selects the Secret holding the agent
	// server Basic-auth password (MULTICA_AGENT_SERVER_PASSWORD); key
	// defaults to "password". It is visible inside every task, so it must
	// not equal the token; the same value is rejected.
	// +kubebuilder:validation:Required
	AgentServerPasswordSecretRef SecretKeySelector `json:"agentServerPasswordSecretRef"`

	// Profiles are the MulticaAXProfiles in this namespace the bridge
	// serves, one Multica runtime each.
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=name
	Profiles []LocalObjectReference `json:"profiles"`

	// Atespace is the AX atespace for tasks and gateways (AX_ATESPACE).
	// Unset: derived from the workspace ID.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Atespace string `json:"atespace,omitempty"`

	// BridgeName is part of the runtimes' identity (MULTICA_BRIDGE_NAME,
	// default "Multica AX"): changing it registers new runtimes; bind their
	// agents to them.
	// +kubebuilder:validation:MinLength=1
	// +optional
	BridgeName string `json:"bridgeName,omitempty"`

	// MaxConcurrency caps the worker's claimed-task pool (MAX_CONCURRENCY).
	// Default 3.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxConcurrency int32 `json:"maxConcurrency,omitempty"`

	// RuntimeIDsConfigMap publishes status.runtimes in a ConfigMap, so other
	// controllers can reference them.
	// +optional
	RuntimeIDsConfigMap *RuntimeIDsConfigMap `json:"runtimeIDsConfigMap,omitempty"`
}

// StandaloneConnection connects a bridge with a Multica user token.
type StandaloneConnection struct {
	// ServerURL is the Multica instance's public HTTPS URL, with a publicly
	// trusted certificate (MULTICA_SERVER_URL). http is accepted only on
	// loopback, for local development.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^https?://[^\s]+$`
	ServerURL string `json:"serverURL"`

	// WorkspaceID is the Multica workspace this bridge serves
	// (MULTICA_WORKSPACE_ID). One MulticaAXBridge per workspace. Unset: read
	// from the tokenSecretRef Secret's "workspaceID" key. The resolved ID is
	// recorded in status.workspaceID and must not change afterwards.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="workspaceID is immutable (it keys the worker's runtime identity)"
	// +optional
	WorkspaceID string `json:"workspaceID,omitempty"`

	// TokenSecretRef selects the Multica user token (MULTICA_TOKEN); key
	// defaults to "token". Any tool may write the Secret; it may also hold
	// the workspace ID under "workspaceID".
	// +kubebuilder:validation:Required
	TokenSecretRef SecretKeySelector `json:"tokenSecretRef"`

	// Visibility is who may bind agents to the runtimes: any workspace
	// member (Workspace) or only the token's account (Private).
	// +kubebuilder:default=Workspace
	// +optional
	Visibility Visibility `json:"visibility,omitempty"`
}

// ManagedConnection connects a bridge with a multica-operator.dev
// MulticaToken.
type ManagedConnection struct {
	// TokenRef names a MulticaToken in this namespace. Its Secret supplies
	// the token and workspace ID, and its server's status.publicURL the
	// server URL.
	// +kubebuilder:validation:Required
	TokenRef LocalObjectReference `json:"tokenRef"`

	// Visibility is set on each MulticaRuntime the operator declares. Unset
	// leaves it to Multica.
	// +optional
	Visibility RuntimeVisibility `json:"visibility,omitempty"`
}

// Visibility is who may bind agents to a runtime.
// +kubebuilder:validation:Enum=Workspace;Private
type Visibility string

// Runtime visibilities. The Multica API calls Workspace "public".
const (
	VisibilityWorkspace Visibility = "Workspace"
	VisibilityPrivate   Visibility = "Private"
)

// RuntimeVisibility is a multica-operator.dev MulticaRuntime visibility.
// +kubebuilder:validation:Enum=Private;Public
type RuntimeVisibility string

// MulticaRuntime visibilities.
const (
	RuntimeVisibilityPrivate RuntimeVisibility = "Private"
	RuntimeVisibilityPublic  RuntimeVisibility = "Public"
)

// RuntimeIDsConfigMap is an owned ConfigMap in the bridge's namespace holding
// each status.runtimes entry's runtime ID under its profile name, for any
// tool to read. A ConfigMap the bridge does not own is left alone and
// reported as ConfigMapConflict. Clearing or renaming it leaves the previous
// one until the bridge is deleted.
type RuntimeIDsConfigMap struct {
	// Name of the ConfigMap.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// Template is metadata stamped on the ConfigMap, e.g. annotations for a
	// namespace-mirroring tool.
	// +optional
	Template *ObjectMetaTemplate `json:"template,omitempty"`
}

// ObjectMetaTemplate is metadata the operator stamps on an object it owns.
// The object's annotations and labels are set to exactly these, plus the
// operator's own labels.
type ObjectMetaTemplate struct {
	// Annotations to stamp.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`

	// Labels to stamp.
	// +kubebuilder:validation:XValidation:rule="self.all(k, !k.startsWith('multica-ax.dev/') && !(k in ['app.kubernetes.io/name', 'app.kubernetes.io/instance', 'app.kubernetes.io/managed-by']))",message="labels must not use the multica-ax.dev/ prefix or the app.kubernetes.io name, instance, and managed-by labels the operator sets"
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
}

// BridgeRuntime is a Multica runtime the bridge registered.
type BridgeRuntime struct {
	// Profile is the MulticaAXProfile the runtime serves.
	Profile string `json:"profile"`

	// RuntimeID is the Multica runtime ID.
	RuntimeID string `json:"runtimeID"`

	// Provider is the runtime's Multica provider type.
	Provider string `json:"provider"`
}

// MulticaAXBridgeStatus reports the rendered worker and its runtimes.
type MulticaAXBridgeStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Ready condition. Ready is True once the worker
	// Deployment is available and every profile's runtime is registered
	// (standalone: with the declared visibility).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// WorkerDeployment points at the worker Deployment this controller owns.
	// +optional
	WorkerDeployment *corev1.LocalObjectReference `json:"workerDeployment,omitempty"`

	// WorkspaceID is the workspace the bridge serves, from
	// standalone.workspaceID or the token Secret. Once recorded, a different
	// value is rejected as InvalidSpec: it keys the runtimes' identity.
	// +optional
	WorkspaceID string `json:"workspaceID,omitempty"`

	// Runtimes are the registered runtimes, one per profile once known.
	// +optional
	// +listType=map
	// +listMapKey=runtimeID
	Runtimes []BridgeRuntime `json:"runtimes,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=multica,shortName=maxb
// +kubebuilder:printcolumn:name="WorkspaceID",type="string",JSONPath=".status.workspaceID"
// +kubebuilder:printcolumn:name="Class",type="string",JSONPath=".spec.bridgeClassName"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaAXBridge connects one Multica workspace to AX: the operator renders
// a single worker Deployment for it from its MulticaAXBridgeClass, the
// MulticaAXProfiles it lists and the MulticaAXAgentCredentials in its
// namespace.
type MulticaAXBridge struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaAXBridgeSpec   `json:"spec,omitempty"`
	Status MulticaAXBridgeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaAXBridgeList is a list of MulticaAXBridge objects.
type MulticaAXBridgeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaAXBridge `json:"items"`
}
