package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
)

// Adoption. A MulticaRuntime adopts, all within its own namespace:
//
//  1. the MulticaAgentBindings its spec.agentBindingSelector matches
//     (standard label-selector semantics: unset matches none, {} matches all);
//  2. the MulticaProfiles those bindings name in spec.profileRef, plus
//     spec.defaultProfileRef. Nothing else adopts a profile.
//
// The default profile is spec.defaultProfileRef, or the one profile the
// adopted bindings share; with more than one candidate it must be set.
// When two adopted bindings resolve to the same agent ID, the older one
// (creationTimestamp, then name) wins and the newer reports AgentConflict.

// selectorMatches applies standard label-selector semantics: a nil selector
// matches nothing and an empty one matches everything. Invalid selectors
// match nothing; the runtime reports them.
func selectorMatches(selector *metav1.LabelSelector, obj client.Object) bool {
	if selector == nil {
		return false
	}
	sel, err := metav1.LabelSelectorAsSelector(selector)
	return err == nil && sel.Matches(labels.Set(obj.GetLabels()))
}

// adoptedBindings returns the bindings rt adopts, oldest first.
func adoptedBindings(rt *multicavaxv1alpha1.MulticaRuntime, all []multicavaxv1alpha1.MulticaAgentBinding) []*multicavaxv1alpha1.MulticaAgentBinding {
	var out []*multicavaxv1alpha1.MulticaAgentBinding
	for i := range all {
		if all[i].Namespace == rt.Namespace && selectorMatches(rt.Spec.AgentBindingSelector, &all[i]) {
			out = append(out, &all[i])
		}
	}
	slices.SortFunc(out, func(a, b *multicavaxv1alpha1.MulticaAgentBinding) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
	})
	return out
}

// adoptedProfiles maps each profile rt adopts to the field that adopts it,
// for messages.
func adoptedProfiles(rt *multicavaxv1alpha1.MulticaRuntime, bindings []*multicavaxv1alpha1.MulticaAgentBinding) map[string]string {
	out := map[string]string{}
	if ref := rt.Spec.DefaultProfileRef; ref != nil {
		out[ref.Name] = "spec.defaultProfileRef"
	}
	for _, b := range bindings {
		if _, ok := out[b.Spec.ProfileRef.Name]; !ok {
			out[b.Spec.ProfileRef.Name] = fmt.Sprintf("agent binding %q", b.Name)
		}
	}
	return out
}

// defaultProfileName picks the default profile among the adopted ones.
func defaultProfileName(rt *multicavaxv1alpha1.MulticaRuntime, profiles map[string]string) (string, error) {
	if ref := rt.Spec.DefaultProfileRef; ref != nil {
		return ref.Name, nil
	}
	switch len(profiles) {
	case 0:
		return "", conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"no profile adopted: set spec.defaultProfileRef, or adopt bindings with spec.agentBindingSelector")
	case 1:
		for name := range profiles {
			return name, nil
		}
	}
	names := slices.Sorted(maps.Keys(profiles))
	return "", conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
		"spec.defaultProfileRef is required: the adopted bindings use more than one profile (%s)", strings.Join(names, ", "))
}

// resolveAgentID resolves a binding's agent: the literal agentID, or the
// trimmed value of the ConfigMap key agentIDFrom selects. A missing object or key is
// AgentUnavailable, an empty value AgentUnresolved.
func resolveAgentID(ctx context.Context, c client.Reader, b *multicavaxv1alpha1.MulticaAgentBinding) (string, error) {
	from := b.Spec.AgentIDFrom
	if from == nil {
		return b.Spec.AgentID, nil
	}
	ref := from.ConfigMapKeyRef
	key := cmp.Or(ref.Key, multicavaxv1alpha1.AgentIDKey)
	var cm corev1.ConfigMap
	err := c.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: ref.Name}, &cm)
	if apierrors.IsNotFound(err) {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnavailable, "agent binding %q: ConfigMap %q not found", b.Name, ref.Name)
	}
	if err != nil {
		return "", fmt.Errorf("get ConfigMap %q: %w", ref.Name, err)
	}
	value, ok := cm.Data[key]
	if !ok {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnavailable, "agent binding %q: ConfigMap %q has no key %q", b.Name, ref.Name, key)
	}
	id := strings.TrimSpace(value)
	if id == "" {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonAgentUnresolved, "agent binding %q: ConfigMap %q key %q is empty", b.Name, ref.Name, key)
	}
	return id, nil
}

// resolvedBinding is an adopted binding with its agent resolved.
type resolvedBinding struct {
	Binding *multicavaxv1alpha1.MulticaAgentBinding
	AgentID string
	// Err is the binding's agent resolution error (a *conditionError).
	Err error
	// ConflictsWith names the older binding that binds the same agent.
	ConflictsWith string
}

// resolveBindings resolves the agents of bindings (oldest first) and marks
// the newer of two bindings for one agent. Only API errors are returned.
func resolveBindings(ctx context.Context, c client.Reader, bindings []*multicavaxv1alpha1.MulticaAgentBinding) ([]resolvedBinding, error) {
	out := make([]resolvedBinding, 0, len(bindings))
	owner := map[string]string{}
	for _, b := range bindings {
		id, err := resolveAgentID(ctx, c, b)
		if err != nil && !isConditionError(err) {
			return nil, err
		}
		rb := resolvedBinding{Binding: b, AgentID: id, Err: err}
		if err == nil {
			if prev, ok := owner[id]; ok {
				rb.ConflictsWith = prev
			} else {
				owner[id] = b.Name
			}
		}
		out = append(out, rb)
	}
	return out, nil
}
