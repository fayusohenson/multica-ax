// +kubebuilder:object:generate=true
// +groupName=multica-ax.dev

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is the API group and version of these types.
	GroupVersion = schema.GroupVersion{Group: "multica-ax.dev", Version: "v1alpha1"}

	// SchemeBuilder registers these types with a scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds these types to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion,
		&MulticaAXBridgeClass{}, &MulticaAXBridgeClassList{},
		&MulticaAXBridge{}, &MulticaAXBridgeList{},
		&MulticaAXProfile{}, &MulticaAXProfileList{},
		&MulticaAXModelEndpoint{}, &MulticaAXModelEndpointList{},
		&MulticaAXAgentCredentials{}, &MulticaAXAgentCredentialsList{},
	)
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
