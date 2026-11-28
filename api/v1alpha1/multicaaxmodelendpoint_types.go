package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaAXModelEndpointSpec is one model API, rendered into the worker
// config under model_endpoints.<name>.
// +kubebuilder:validation:XValidation:rule="!(has(self.models) && size(self.models) > 0 && has(self.include) && size(self.include) > 0)",message="models and include are mutually exclusive: include filters discovered models, which a static models list turns off"
type MulticaAXModelEndpointSpec struct {
	// Type is the API the endpoint speaks. Claude Code needs Anthropic,
	// Codex OpenAIResponses with bearer auth; OpenCode runs on any.
	// +kubebuilder:validation:Required
	Type ModelEndpointType `json:"type"`

	// BaseURL is the https API base on a public host (base_url). Default: the
	// type's public API (Anthropic without /v1).
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:Pattern=`^https://[^\s/?#@]+(/[^\s?#]*)?$`
	// +optional
	BaseURL string `json:"baseURL,omitempty"`

	// Auth is the credential the gateway injects on requests to the endpoint.
	// +optional
	Auth ModelEndpointAuth `json:"auth,omitempty"`

	// Models is a static model catalog (models) that turns off discovery.
	// +listType=map
	// +listMapKey=id
	// +optional
	Models []EndpointModel `json:"models,omitempty"`

	// Include filters the discovered model IDs by glob (include), e.g.
	// "claude-*". Empty keeps every discovered model.
	// +listType=set
	// +optional
	Include []string `json:"include,omitempty"`
}

// ModelEndpointType is a model API.
// +kubebuilder:validation:Enum=Anthropic;OpenAIResponses;OpenAIChat;Google
type ModelEndpointType string

// Model endpoint types.
const (
	ModelEndpointAnthropic       ModelEndpointType = "Anthropic"
	ModelEndpointOpenAIResponses ModelEndpointType = "OpenAIResponses"
	ModelEndpointOpenAIChat      ModelEndpointType = "OpenAIChat"
	ModelEndpointGoogle          ModelEndpointType = "Google"
)

// ModelEndpointAuth is a model endpoint's credential.
type ModelEndpointAuth struct {
	// SecretRef selects the key's Secret in the credential namespace. Default
	// multica-endpoint-<endpoint>, key "api-key", holding the raw key.
	// +optional
	SecretRef *SecretKeySelector `json:"secretRef,omitempty"`

	// Header the gateway replaces. Default per type: Anthropic "x-api-key",
	// Google "x-goog-api-key", otherwise "Authorization".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[!#$%&'*+.^_|~0-9A-Za-z-]+$`
	// +kubebuilder:validation:XValidation:rule="!(self.lowerAscii() in ['host', 'content-length', 'transfer-encoding', 'connection', 'cookie', 'proxy-authorization', 'te', 'upgrade', 'keep-alive', 'trailer'])",message="header must not be a hop-by-hop, framing, Host or Cookie header"
	// +optional
	Header string `json:"header,omitempty"`

	// Prefix written before the key, printable ASCII; "" sends the raw key.
	// Default "Bearer " on Authorization, none otherwise.
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[ -~]*$`
	// +optional
	Prefix *string `json:"prefix,omitempty"`
}

// EndpointModel is one entry of a static model catalog.
type EndpointModel struct {
	// ID is the model ID the API takes.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	ID string `json:"id"`

	// Label is the name Multica shows. Default the ID.
	// +optional
	Label string `json:"label,omitempty"`
}

// MulticaAXModelEndpointStatus reports whether the endpoint is valid and who
// uses it.
type MulticaAXModelEndpointStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Accepted condition: False with InvalidSpec when
	// the worker's config loader rejects the endpoint.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Profiles are the MulticaAXProfiles that list this endpoint in
	// spec.modelEndpoints.
	// +optional
	// +listType=set
	Profiles []string `json:"profiles,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:categories=multica,shortName=maxme
// +kubebuilder:printcolumn:name="Type",type="string",JSONPath=".spec.type"
// +kubebuilder:printcolumn:name="BaseURL",type="string",JSONPath=".spec.baseURL"
// +kubebuilder:printcolumn:name="Profiles",type="string",JSONPath=".status.profiles",priority=1
// +kubebuilder:printcolumn:name="Accepted",type="string",JSONPath=".status.conditions[?(@.type=='Accepted')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Accepted')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaAXModelEndpoint is a model API that MulticaAXProfiles in its
// namespace route runs to. The key lives in a referenced Secret.
type MulticaAXModelEndpoint struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaAXModelEndpointSpec   `json:"spec,omitempty"`
	Status MulticaAXModelEndpointStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaAXModelEndpointList is a list of MulticaAXModelEndpoint objects.
type MulticaAXModelEndpointList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaAXModelEndpoint `json:"items"`
}
