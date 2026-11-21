package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaRuntimeSpec is the desired state of one workspace binding. The
// install settings come from the MulticaRuntimeClass it names.
type MulticaRuntimeSpec struct {
	// RuntimeClassName names the cluster-scoped MulticaRuntimeClass whose
	// install settings (AX, atenet, tasks, worker image, journal) the worker
	// uses.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	RuntimeClassName string `json:"runtimeClassName"`

	// ServerURL is the Multica instance's public HTTPS URL, with a publicly
	// trusted certificate (MULTICA_SERVER_URL). http is accepted only on
	// loopback, for local development.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^https?://[^\s]+$`
	ServerURL string `json:"serverURL"`

	// WorkspaceID is the Multica workspace this binding serves
	// (MULTICA_WORKSPACE_ID). One MulticaRuntime per workspace. Unset: read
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

	// AgentServerPasswordSecretRef selects the Secret holding the agent
	// server Basic-auth password (MULTICA_AGENT_SERVER_PASSWORD); key
	// defaults to "password". It is visible inside every task, so it must
	// not equal the token; the same value is rejected.
	// +kubebuilder:validation:Required
	AgentServerPasswordSecretRef SecretKeySelector `json:"agentServerPasswordSecretRef"`

	// Visibility is who may bind agents to the runtime: any workspace member
	// (Workspace) or only the token's account (Private).
	// +kubebuilder:default=Workspace
	// +optional
	Visibility Visibility `json:"visibility,omitempty"`

	// Atespace is the AX atespace for tasks and gateways (AX_ATESPACE).
	// Unset: derived from the workspace ID.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Atespace string `json:"atespace,omitempty"`

	// BridgeName is the runtime display name the bridge registers as
	// (MULTICA_BRIDGE_NAME). Default "Multica AX". It is part of the
	// runtime's identity: changing it registers a new runtime.
	// +kubebuilder:validation:MinLength=1
	// +optional
	BridgeName string `json:"bridgeName,omitempty"`

	// Provider is the runtime identity (MULTICA_PROVIDER). Default
	// "multica_ax". Changing it registers a new runtime; rebind its agents.
	// +kubebuilder:validation:Pattern=`^\S+$`
	// +optional
	Provider string `json:"provider,omitempty"`

	// MaxConcurrency caps the worker's claimed-task pool (MAX_CONCURRENCY).
	// Default 3.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxConcurrency int32 `json:"maxConcurrency,omitempty"`

	// AgentBindingSelector adopts the MulticaAgentBindings in this namespace
	// whose labels match. Standard label-selector semantics: unset adopts
	// none, {} adopts every binding in the namespace. The profiles the
	// adopted bindings name are adopted with them.
	// +optional
	AgentBindingSelector *metav1.LabelSelector `json:"agentBindingSelector,omitempty"`

	// DefaultProfileRef names the MulticaProfile agents without a binding
	// run with (default_profile). It is adopted with the bindings' profiles.
	// Required unless the adopted bindings all name the same profile.
	// +optional
	DefaultProfileRef *LocalObjectReference `json:"defaultProfileRef,omitempty"`

	// RuntimeIDConfigMap publishes status.runtimeID in a ConfigMap, so other
	// controllers can reference it.
	// +optional
	RuntimeIDConfigMap *RuntimeIDConfigMap `json:"runtimeIDConfigMap,omitempty"`
}

// Visibility is who may bind agents to a runtime.
// +kubebuilder:validation:Enum=Workspace;Private
type Visibility string

// Runtime visibilities. The Multica API calls Workspace "public".
const (
	VisibilityWorkspace Visibility = "Workspace"
	VisibilityPrivate   Visibility = "Private"
)

// RuntimeIDConfigMap is an owned ConfigMap in the runtime's namespace holding
// status.runtimeID under key "runtimeID", for any tool to read. A ConfigMap
// the runtime does not own is left alone and reported as ConfigMapConflict.
// Clearing or renaming it leaves the previous one until the runtime is
// deleted.
type RuntimeIDConfigMap struct {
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

// MulticaRuntimeStatus reports the rendered worker.
type MulticaRuntimeStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Ready condition. Ready is True once the worker
	// Deployment is available and the worker's runtime is registered with
	// the declared visibility.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// WorkerDeployment points at the worker Deployment this controller owns.
	// +optional
	WorkerDeployment *corev1.LocalObjectReference `json:"workerDeployment,omitempty"`

	// WorkspaceID is the workspace the runtime serves, from spec.workspaceID
	// or the token Secret. Once recorded, a different value is rejected as
	// InvalidSpec: it keys the worker's runtime identity.
	// +optional
	WorkspaceID string `json:"workspaceID,omitempty"`

	// RuntimeID is the Multica runtime the worker registered, once it has.
	// +optional
	RuntimeID string `json:"runtimeID,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=multica,shortName=mrt
// +kubebuilder:printcolumn:name="RuntimeID",type="string",JSONPath=".status.runtimeID"
// +kubebuilder:printcolumn:name="WorkspaceID",type="string",JSONPath=".status.workspaceID"
// +kubebuilder:printcolumn:name="Class",type="string",JSONPath=".spec.runtimeClassName"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaRuntime binds one Multica workspace to AX: the operator renders a
// single worker Deployment for it from its MulticaRuntimeClass and the
// MulticaAgentBindings and MulticaProfiles it adopts.
type MulticaRuntime struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaRuntimeSpec   `json:"spec,omitempty"`
	Status MulticaRuntimeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaRuntimeList is a list of MulticaRuntime objects.
type MulticaRuntimeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaRuntime `json:"items"`
}
