package kube

import (
	"strings"

	"github.com/fayusohenson/multica-ax/internal/egress"
)

// Opt-in annotations for a shared credential namespace: comma-separated
// lists, "*" allows all.
const (
	AllowedNamespacesAnnotation = "multica-ax.dev/allowed-namespaces"
	AllowedHostsAnnotation      = "multica-ax.dev/allowed-hosts"
)

// SecretAllows reports whether a Secret's annotations open it to a bridge
// namespace for egress to host.
func SecretAllows(annotations map[string]string, namespace, host string) bool {
	return listAllows(annotations[AllowedNamespacesAnnotation], namespace, false) &&
		listAllows(annotations[AllowedHostsAnnotation], egress.NormalizeHost(host), true)
}

func listAllows(list, value string, isHost bool) bool {
	for v := range strings.SplitSeq(list, ",") {
		v = strings.TrimSpace(v)
		if isHost {
			v = egress.NormalizeHost(v)
		}
		if v == "*" || v != "" && v == value {
			return true
		}
	}
	return false
}
