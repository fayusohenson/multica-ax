package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
)

// Agent credentials. Every MulticaAXAgentCredentials in a bridge's namespace
// whose agent resolves applies to the bridge. When two resolve to the same
// agent ID, the older one (creationTimestamp, then name) wins and the newer
// reports AgentConflict.

// sortedCredentials returns all, oldest first.
func sortedCredentials(all []multicavaxv1alpha1.MulticaAXAgentCredentials) []*multicavaxv1alpha1.MulticaAXAgentCredentials {
	out := make([]*multicavaxv1alpha1.MulticaAXAgentCredentials, 0, len(all))
	for i := range all {
		out = append(out, &all[i])
	}
	slices.SortFunc(out, func(a, b *multicavaxv1alpha1.MulticaAXAgentCredentials) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
	})
	return out
}

// resolveAgentID resolves the credentials' agent: the literal agentID, the
// trimmed value of the ConfigMap key agentIDFrom selects, or the agentRef
// MulticaAgent's status.agentID. A missing object or key is AgentUnavailable,
// an empty value AgentUnresolved.
func resolveAgentID(ctx context.Context, c client.Reader, cr *multicavaxv1alpha1.MulticaAXAgentCredentials) (string, error) {
	if ref := cr.Spec.AgentRef; ref != nil {
		agent, err := getMulticaObject(ctx, c, multicaAgentGVK, cr.Namespace, ref.Name,
			fmt.Sprintf("agent credentials %q spec.agentRef", cr.Name), multicavaxv1alpha1.ReasonAgentUnavailable)
		if err != nil {
			return "", err
		}
		id, _, _ := unstructured.NestedString(agent.Object, "status", "agentID")
		if id = strings.TrimSpace(id); id == "" {
			return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnresolved, "agent credentials %q: MulticaAgent %q has no status.agentID yet", cr.Name, ref.Name)
		}
		return id, nil
	}
	from := cr.Spec.AgentIDFrom
	if from == nil {
		return cr.Spec.AgentID, nil
	}
	ref := from.ConfigMapKeyRef
	key := cmp.Or(ref.Key, multicavaxv1alpha1.AgentIDKey)
	var cm corev1.ConfigMap
	err := c.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: ref.Name}, &cm)
	if apierrors.IsNotFound(err) {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnavailable, "agent credentials %q: ConfigMap %q not found", cr.Name, ref.Name)
	}
	if err != nil {
		return "", fmt.Errorf("get ConfigMap %q: %w", ref.Name, err)
	}
	value, ok := cm.Data[key]
	if !ok {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnavailable, "agent credentials %q: ConfigMap %q has no key %q", cr.Name, ref.Name, key)
	}
	id := strings.TrimSpace(value)
	if id == "" {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnresolved, "agent credentials %q: ConfigMap %q key %q is empty", cr.Name, ref.Name, key)
	}
	return id, nil
}

// resolvedCredentials are agent credentials with their agent resolved.
type resolvedCredentials struct {
	Credentials *multicavaxv1alpha1.MulticaAXAgentCredentials
	AgentID     string
	// Err is the agent resolution error (a *conditionError).
	Err error
	// ConflictsWith names the older credentials for the same agent.
	ConflictsWith string
}

// resolveCredentials resolves the agents of creds (oldest first) and marks
// the newer of two credentials for one agent. Only API errors are returned.
func resolveCredentials(ctx context.Context, c client.Reader, creds []*multicavaxv1alpha1.MulticaAXAgentCredentials) ([]resolvedCredentials, error) {
	out := make([]resolvedCredentials, 0, len(creds))
	owner := map[string]string{}
	for _, cr := range creds {
		id, err := resolveAgentID(ctx, c, cr)
		if err != nil && !isConditionError(err) {
			return nil, err
		}
		rc := resolvedCredentials{Credentials: cr, AgentID: id, Err: err}
		if err == nil {
			if prev, ok := owner[id]; ok {
				rc.ConflictsWith = prev
			} else {
				owner[id] = cr.Name
			}
		}
		out = append(out, rc)
	}
	return out, nil
}

// listsProfile reports whether br lists the profile name.
func listsProfile(br *multicavaxv1alpha1.MulticaAXBridge, name string) bool {
	return slices.ContainsFunc(br.Spec.Profiles, func(p multicavaxv1alpha1.LocalObjectReference) bool { return p.Name == name })
}
