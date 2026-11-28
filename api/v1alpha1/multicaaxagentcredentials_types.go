package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaAXAgentCredentialsSpec gives one Multica agent egress credentials.
// +kubebuilder:validation:XValidation:rule="[has(self.agentID), has(self.agentIDFrom), has(self.agentRef)].exists_one(x, x)",message="exactly one of agentID, agentIDFrom and agentRef must be set"
type MulticaAXAgentCredentialsSpec struct {
	// AgentID is the Multica agent the credentials apply to (the
	// agent_bindings map key).
	// +kubebuilder:validation:MinLength=1
	// +optional
	AgentID string `json:"agentID,omitempty"`

	// AgentIDFrom reads the agent ID from a ConfigMap key in the same
	// namespace, for an agent another tool creates. The key defaults to
	// "agentID" and the value is trimmed; the credentials wait while it is
	// missing or empty.
	// +optional
	AgentIDFrom *AgentIDSource `json:"agentIDFrom,omitempty"`

	// AgentRef names a multica-operator.dev MulticaAgent in the same
	// namespace; its status.agentID is the agent. The credentials wait until
	// it is set.
	// +optional
	AgentRef *LocalObjectReference `json:"agentRef,omitempty"`

	// Credentials are agent-scoped egress credentials: they apply only to
	// runs of this agent, whatever runtime it is bound to. The Secret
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

// MulticaAXAgentCredentialsStatus reports the resolved agent and the bridges
// that apply the credentials.
type MulticaAXAgentCredentialsStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Ready condition: AgentUnavailable,
	// AgentUnresolved, MulticaOperatorMissing or AgentConflict when the
	// credentials cannot take effect.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// AgentID is the resolved agent, once it is known.
	// +optional
	AgentID string `json:"agentID,omitempty"`

	// Bridges are the MulticaAXBridges that apply the credentials: once the
	// agent resolves without a conflict, every bridge in the namespace that
	// its class lets run a worker and whose credential Secrets allow it.
	// +optional
	// +listType=set
	Bridges []string `json:"bridges,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=multicaaxagentcredentials,singular=multicaaxagentcredentials,categories=multica,shortName=maxac
// +kubebuilder:printcolumn:name="AgentID",type="string",JSONPath=".status.agentID"
// +kubebuilder:printcolumn:name="Bridges",type="string",JSONPath=".status.bridges",priority=1
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaAXAgentCredentials are agent-scoped egress credentials. Every
// MulticaAXBridge in the namespace applies them; the agent's profile comes
// from the runtime it is bound to.
type MulticaAXAgentCredentials struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaAXAgentCredentialsSpec   `json:"spec,omitempty"`
	Status MulticaAXAgentCredentialsStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaAXAgentCredentialsList is a list of MulticaAXAgentCredentials
// objects.
type MulticaAXAgentCredentialsList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaAXAgentCredentials `json:"items"`
}
