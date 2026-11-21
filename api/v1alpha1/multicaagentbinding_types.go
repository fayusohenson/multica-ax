package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaAgentBindingSpec binds one Multica agent to a profile.
// +kubebuilder:validation:XValidation:rule="has(self.agentID) != has(self.agentIDFrom)",message="exactly one of agentID and agentIDFrom must be set"
type MulticaAgentBindingSpec struct {
	// AgentID is the Multica agent the binding keys on (the agent_bindings
	// map key).
	// +kubebuilder:validation:MinLength=1
	// +optional
	AgentID string `json:"agentID,omitempty"`

	// AgentIDFrom reads the agent ID from a ConfigMap key in the binding's
	// namespace, for an agent another tool creates. The key defaults to
	// "agentID" and the value is trimmed; the binding waits while it is
	// missing or empty.
	// +optional
	AgentIDFrom *AgentIDSource `json:"agentIDFrom,omitempty"`

	// ProfileRef names the MulticaProfile this agent runs with. A runtime
	// that adopts the binding adopts the profile with it.
	// +kubebuilder:validation:Required
	ProfileRef LocalObjectReference `json:"profileRef"`

	// Credentials are agent-scoped egress credentials: they apply only to
	// runs of this agent, whatever profile it resolves to. The Secret
	// defaults to multica-agent-cred-<agentID>-<host>, key "token": a raw
	// key for Bearer, base64("user:pat") for Basic.
	// +listType=map
	// +listMapKey=host
	// +optional
	Credentials []HostCredential `json:"credentials,omitempty"`
}

// AgentIDSource selects the key holding an agent ID. It is a ConfigMap, not
// a Secret, because the value is published in status.
type AgentIDSource struct {
	ConfigMapKeyRef ConfigMapKeySelector `json:"configMapKeyRef"`
}

// MulticaAgentBindingStatus reports the resolved agent and who adopts the
// binding.
type MulticaAgentBindingStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Ready condition: AgentUnavailable,
	// AgentUnresolved, ProfileUnavailable or AgentConflict when the binding
	// cannot take effect.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// AgentID is the agent the binding keys on: spec.agentID, or the
	// agentIDFrom value once it is set.
	// +optional
	AgentID string `json:"agentID,omitempty"`

	// Runtimes are the MulticaRuntimes whose agentBindingSelector matches
	// this binding.
	// +optional
	// +listType=set
	Runtimes []string `json:"runtimes,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=multica,shortName=mab
// +kubebuilder:printcolumn:name="AgentID",type="string",JSONPath=".status.agentID"
// +kubebuilder:printcolumn:name="Profile",type="string",JSONPath=".spec.profileRef.name"
// +kubebuilder:printcolumn:name="Runtimes",type="string",JSONPath=".status.runtimes",priority=1
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaAgentBinding maps a Multica agent to a profile plus agent-scoped
// credentials. MulticaRuntimes adopt bindings by spec.agentBindingSelector.
type MulticaAgentBinding struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaAgentBindingSpec   `json:"spec,omitempty"`
	Status MulticaAgentBindingStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaAgentBindingList is a list of MulticaAgentBinding objects.
type MulticaAgentBindingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaAgentBinding `json:"items"`
}
