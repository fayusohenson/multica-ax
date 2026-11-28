package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/identity"
)

// The multica-operator.dev kinds a managed bridge reads and declares. They
// are handled unstructured, so the operator has no Go dependency on
// multica-operator and runs without its CRDs.
var (
	multicaOperatorVersion   = schema.GroupVersion{Group: "multica-operator.dev", Version: "v1alpha1"}
	multicaTokenGVK          = multicaOperatorVersion.WithKind("MulticaToken")
	multicaServerGVK         = multicaOperatorVersion.WithKind("MulticaServer")
	multicaServiceAccountGVK = multicaOperatorVersion.WithKind("MulticaServiceAccount")
	multicaAgentGVK          = multicaOperatorVersion.WithKind("MulticaAgent")
	multicaRuntimeGVK        = multicaOperatorVersion.WithKind("MulticaRuntime")
)

func newUnstructured(gvk schema.GroupVersionKind) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	return u
}

func operatorMissing(field string, gvk schema.GroupVersionKind) error {
	return conditionErrorf(multicavaxv1alpha1.ReasonMulticaOperatorMissing,
		"%s: the %s %s CRD is not installed; install multica-operator", field, gvk.Group, gvk.Kind)
}

func getMulticaObject(ctx context.Context, c client.Reader, gvk schema.GroupVersionKind, namespace, name, field, notFoundReason string) (*unstructured.Unstructured, error) {
	u := newUnstructured(gvk)
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, u)
	switch {
	case meta.IsNoMatchError(err):
		return nil, operatorMissing(field, gvk)
	case apierrors.IsNotFound(err):
		return nil, conditionErrorf(notFoundReason, "%s: %s %q not found in namespace %q", field, gvk.Kind, name, namespace)
	case err != nil:
		return nil, fmt.Errorf("get %s %q: %w", gvk.Kind, name, err)
	}
	return u, nil
}

// managedConnection finds the server URL through the MulticaToken's
// MulticaServer, directly or through its MulticaServiceAccount.
func (r *MulticaAXBridgeReconciler) managedConnection(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*connection, error) {
	const field = "spec.managed.tokenRef"
	name := br.Spec.Managed.TokenRef.Name
	token, err := getMulticaObject(ctx, r.Client, multicaTokenGVK, br.Namespace, name, field, multicavaxv1alpha1.ReasonTokenUnavailable)
	if err != nil {
		return nil, err
	}
	// A field of the wrong type is reported, not read as unset.
	malformed := func(obj *unstructured.Unstructured, err error) error {
		return conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%s: %s %q: %v", field, obj.GetKind(), obj.GetName(), err)
	}
	secretName, _, err := unstructured.NestedString(token.Object, "spec", "secretName")
	if err != nil {
		return nil, malformed(token, err)
	}
	account, hasAccount, err := unstructured.NestedMap(token.Object, "spec", "accountRef")
	if err != nil {
		return nil, malformed(token, err)
	}
	refs := map[string]any{}
	var serverName string
	if hasAccount {
		refs["accountRef"] = account
		accountName, _, err := unstructured.NestedString(account, "name")
		if err != nil {
			return nil, malformed(token, err)
		}
		sa, err := getMulticaObject(ctx, r.Client, multicaServiceAccountGVK, br.Namespace, accountName,
			fmt.Sprintf("%s: MulticaToken %q spec.accountRef", field, name), multicavaxv1alpha1.ReasonTokenUnavailable)
		if err != nil {
			return nil, err
		}
		if serverName, _, err = unstructured.NestedString(sa.Object, "spec", "serverRef", "name"); err != nil {
			return nil, malformed(sa, err)
		}
	} else {
		server, ok, err := unstructured.NestedMap(token.Object, "spec", "serverRef")
		if err != nil {
			return nil, malformed(token, err)
		}
		if !ok {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%s: MulticaToken %q has neither serverRef nor accountRef", field, name)
		}
		workspace, ok, err := unstructured.NestedMap(token.Object, "spec", "workspaceRef")
		if err != nil {
			return nil, malformed(token, err)
		}
		if !ok {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
				"%s: MulticaToken %q has serverRef but no workspaceRef; the bridge needs the workspace ID it writes to the Secret", field, name)
		}
		refs["serverRef"], refs["workspaceRef"] = server, workspace
		if serverName, _, err = unstructured.NestedString(server, "name"); err != nil {
			return nil, malformed(token, err)
		}
	}
	server, err := getMulticaObject(ctx, r.Client, multicaServerGVK, br.Namespace, serverName,
		fmt.Sprintf("%s: MulticaToken %q server", field, name), multicavaxv1alpha1.ReasonTokenUnavailable)
	if err != nil {
		return nil, err
	}
	url, _, err := unstructured.NestedString(server.Object, "status", "publicURL")
	if err != nil {
		return nil, malformed(server, err)
	}
	if url == "" {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonTokenUnresolved,
			"%s: MulticaServer %q has no status.publicURL yet", field, serverName)
	}
	return &connection{
		ServerURL:      url,
		ServerURLField: fmt.Sprintf("MulticaServer %s status.publicURL", serverName),
		TokenField:     fmt.Sprintf("%s (MulticaToken %s spec.secretName)", field, name),
		TokenRef:       multicavaxv1alpha1.SecretKeySelector{Name: secretName, Key: "token"},
		RuntimeRefs:    refs,
	}, nil
}

// Annotations naming a MulticaRuntime's profile and harness.
const (
	profileAnnotation = "multica-ax.dev/profile"
	harnessAnnotation = "multica-ax.dev/harness"
)

// multicaRuntimeName adds a hash, since the readable part alone is ambiguous.
func multicaRuntimeName(bridge, profile, harness string) string {
	return identity.ShortName(labelChars(bridge+"-"+profile+"-"+harness), identity.HashSuffix(bridge+"/"+profile+"/"+harness), maxLabel, "-")
}

func (n nativeRuntime) bridgeRuntime(id string) multicavaxv1alpha1.BridgeRuntime {
	return multicavaxv1alpha1.BridgeRuntime{Profile: n.Profile, Harness: crHarness[n.Harness], RuntimeID: id, Provider: n.Provider}
}

func readyCondition(obj *unstructured.Unstructured) map[string]any {
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, c := range conditions {
		if cond, _ := c.(map[string]any); cond["type"] == "Ready" {
			return cond
		}
	}
	return nil
}

// runtimeUnregistered reports a MulticaRuntime whose Ready reason is
// RuntimeNotRegistered: multica-operator keeps the stale runtime ID then.
func runtimeUnregistered(obj *unstructured.Unstructured) bool {
	return readyCondition(obj)["reason"] == "RuntimeNotRegistered"
}

// optionalRuntimeKeys are spec keys ensureMulticaRuntimes sets only sometimes.
var optionalRuntimeKeys = []string{"serverRef", "accountRef", "workspaceRef"}

// mergeRuntimeSpec leaves keys the bridge never sets as they are.
func mergeRuntimeSpec(obj *unstructured.Unstructured, owned map[string]any) {
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")
	if spec == nil {
		spec = map[string]any{}
	}
	for _, k := range optionalRuntimeKeys {
		delete(spec, k)
	}
	maps.Copy(spec, owned)
	obj.Object["spec"] = spec
}

// immutableRuntimeKeys are the MulticaRuntime spec keys multica-operator
// rejects changes to.
var immutableRuntimeKeys = []string{"serverRef", "accountRef", "workspaceRef"}

// replaceStaleRuntime deletes obj when its immutable refs differ from owned's,
// orphaned first so multica-operator finds the runtime again by match. It
// reports whether the MulticaRuntime is terminating.
func (r *MulticaAXBridgeReconciler) replaceStaleRuntime(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, obj *unstructured.Unstructured, owned map[string]any) (bool, error) {
	cur := newUnstructured(multicaRuntimeGVK)
	err := r.Get(ctx, client.ObjectKeyFromObject(obj), cur)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil || !managedBy(cur, br) {
		return false, err
	}
	if cur.GetDeletionTimestamp() == nil {
		spec, _, _ := unstructured.NestedMap(cur.Object, "spec")
		same := true
		for _, k := range immutableRuntimeKeys {
			same = same && equality.Semantic.DeepEqual(spec[k], owned[k])
		}
		if same {
			return false, nil
		}
		if err := r.orphanRuntime(ctx, cur); err != nil {
			return false, err
		}
		if err := r.deleteRuntime(ctx, cur); err != nil {
			return false, fmt.Errorf("change its refs: %w", err)
		}
		if err := r.Get(ctx, client.ObjectKeyFromObject(obj), cur); apierrors.IsNotFound(err) {
			return false, nil
		} else if err != nil {
			return false, err
		}
	}
	return true, nil
}

func (r *MulticaAXBridgeReconciler) orphanRuntime(ctx context.Context, obj *unstructured.Unstructured) error {
	if policy, _, _ := unstructured.NestedString(obj.Object, "spec", "deletionPolicy"); policy == "Orphan" {
		return nil
	}
	patch := client.MergeFrom(obj.DeepCopy())
	if err := unstructured.SetNestedField(obj.Object, "Orphan", "spec", "deletionPolicy"); err != nil {
		return err
	}
	if err := r.Patch(ctx, obj, patch); err != nil {
		return fmt.Errorf("set MulticaRuntime %q deletionPolicy Orphan: %w", obj.GetName(), err)
	}
	return nil
}

type runtimeKey struct{ Profile, Harness string }

// listMulticaRuntimes returns nil without the CRD.
func (r *MulticaAXBridgeReconciler) listMulticaRuntimes(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(multicaOperatorVersion.WithKind("MulticaRuntimeList"))
	err := r.List(ctx, list, client.InNamespace(br.Namespace), client.MatchingLabels{bridgeLabel: br.Name})
	switch {
	case meta.IsNoMatchError(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("list MulticaRuntimes: %w", err)
	}
	return list.Items, nil
}

// runtimeSync's Kept is nil when an error cut the reconcile short before
// pruning.
type runtimeSync struct {
	Found     []multicavaxv1alpha1.BridgeRuntime
	Processed map[runtimeKey]bool
	Kept      map[runtimeKey]bool
}

// ensureMulticaRuntimes declares MulticaRuntimes with deletionPolicy Delete.
func (r *MulticaAXBridgeReconciler) ensureMulticaRuntimes(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, in *bridgeInputs) (runtimeSync, error) {
	const field = "spec.managed"
	sync := runtimeSync{Processed: map[runtimeKey]bool{}}
	existing, err := r.listMulticaRuntimes(ctx, br)
	if err != nil {
		return sync, err
	}
	want := map[string]bool{}
	var terminating []string
	for _, n := range in.Render.Runtimes {
		spec := runtime.DeepCopyJSON(in.Conn.RuntimeRefs)
		spec["match"] = map[string]any{"daemonID": n.DaemonID, "provider": n.Provider}
		spec["deletionPolicy"] = "Delete"
		spec["visibility"] = runtimeVisibility(br.Spec.Visibility)
		obj := newUnstructured(multicaRuntimeGVK)
		obj.SetName(multicaRuntimeName(br.Name, n.Profile, n.Harness))
		obj.SetNamespace(br.Namespace)
		want[obj.GetName()] = true
		stale, err := r.replaceStaleRuntime(ctx, br, obj, spec)
		if err == nil && stale {
			sync.Processed[runtimeKey{n.Profile, n.Harness}] = true
			terminating = append(terminating, obj.GetName())
			continue
		}
		if err == nil {
			err = r.ensureOwned(ctx, br, obj, workerConflict(ctx, br, "MulticaRuntime", obj), func() {
				mergeRuntimeSpec(obj, spec)
				annotations := obj.GetAnnotations()
				if annotations == nil {
					annotations = map[string]string{}
				}
				annotations[profileAnnotation], annotations[harnessAnnotation] = n.Profile, n.Harness
				obj.SetAnnotations(annotations)
			})
		}
		switch {
		case meta.IsNoMatchError(err):
			return sync, operatorMissing(field, multicaRuntimeGVK)
		case apierrors.IsInvalid(err):
			return sync, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "MulticaRuntime %s/%s rejected the bridge's spec: %v",
				obj.GetNamespace(), obj.GetName(), err)
		case err != nil:
			return sync, err
		}
		sync.Processed[runtimeKey{n.Profile, n.Harness}] = true
		id, _, _ := unstructured.NestedString(obj.Object, "status", "runtimeID")
		daemonID, _, _ := unstructured.NestedString(obj.Object, "status", "daemonID")
		provider, _, _ := unstructured.NestedString(obj.Object, "status", "provider")
		if id != "" && daemonID == n.DaemonID && provider == n.Provider && !runtimeUnregistered(obj) {
			sync.Found = append(sync.Found, n.bridgeRuntime(id))
		}
	}
	kept, err := r.pruneMulticaRuntimes(ctx, br, in.Adopted, existing, want)
	if err != nil {
		return sync, err
	}
	sync.Kept = kept
	if len(terminating) > 0 {
		return sync, conditionErrorf(multicavaxv1alpha1.ReasonPending,
			"waiting for MulticaRuntime %s to finish deleting; it stays InUse while agents are bound to its runtime", strings.Join(terminating, ", "))
	}
	return sync, nil
}

func (r *MulticaAXBridgeReconciler) deleteRuntime(ctx context.Context, obj *unstructured.Unstructured) error {
	uid, rv := obj.GetUID(), obj.GetResourceVersion()
	if err := r.Delete(ctx, obj, client.Preconditions{UID: &uid, ResourceVersion: &rv}); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete MulticaRuntime %q: %w", obj.GetName(), err)
	}
	return nil
}

// pruneMulticaRuntimes deletes the MulticaRuntimes of br whose runtime is
// gone for good:
//   - those of a deleted profile, or one now served by another bridge;
//   - those of an Accepted profile's harness no longer served: deleted with
//     the runtime if removed from spec.harnesses, else orphaned first.
//
// A rejected or mistyped profile keeps its runtimes.
func (r *MulticaAXBridgeReconciler) pruneMulticaRuntimes(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult, existing []unstructured.Unstructured, want map[string]bool) (map[runtimeKey]bool, error) {
	kept := map[runtimeKey]bool{}
	profiles := map[string]*multicavaxv1alpha1.MulticaAXProfile{}
	for i := range existing {
		obj := &existing[i]
		if want[obj.GetName()] || !metav1.IsControlledBy(obj, br) || obj.GetDeletionTimestamp() != nil {
			continue
		}
		name, harness := obj.GetAnnotations()[profileAnnotation], obj.GetAnnotations()[harnessAnnotation]
		p, cached := profiles[name]
		if !cached {
			p = &multicavaxv1alpha1.MulticaAXProfile{}
			err := r.Get(ctx, client.ObjectKey{Namespace: br.Namespace, Name: name}, p)
			switch {
			case apierrors.IsNotFound(err):
				p = nil
			case err != nil:
				return nil, fmt.Errorf("get MulticaAXProfile %q: %w", name, err)
			}
			profiles[name] = p
		}
		prune, orphan, err := r.runtimeGone(ctx, br, adopted, p, harness)
		if err != nil {
			return nil, err
		}
		if !prune {
			kept[runtimeKey{name, harness}] = true
			continue
		}
		if orphan {
			if err := r.orphanRuntime(ctx, obj); client.IgnoreNotFound(err) != nil {
				return nil, err
			}
		}
		if err := r.deleteRuntime(ctx, obj); err != nil {
			return nil, err
		}
	}
	return kept, nil
}

// runtimeGone takes a nil p for a deleted profile.
func (r *MulticaAXBridgeReconciler) runtimeGone(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult, p *multicavaxv1alpha1.MulticaAXProfile, harness string) (prune, orphan bool, err error) {
	if p == nil || p.DeletionTimestamp != nil {
		return true, false, nil
	}
	if p.Spec.BridgeRef.Name != br.Name {
		served, err := r.servedElsewhere(ctx, p)
		return served, false, err
	}
	accepted, ok := adopted.Profiles[p.Name]
	if !ok {
		return false, false, nil
	}
	if len(accepted.Harnesses) == 0 {
		return true, true, nil
	}
	return !slices.Contains(accepted.Harnesses, harness), false, nil
}

func (r *MulticaAXBridgeReconciler) servedElsewhere(ctx context.Context, p *multicavaxv1alpha1.MulticaAXProfile) (bool, error) {
	var other multicavaxv1alpha1.MulticaAXBridge
	err := r.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: p.Spec.BridgeRef.Name}, &other)
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("get MulticaAXBridge %q: %w", p.Spec.BridgeRef.Name, err)
	}
	credNS, err := bridgeServing(ctx, r.Client, &other, r.WatchNamespace)
	if err == nil {
		_, _, err = acceptProfile(ctx, r.Client, r.APIReader, p, credNS)
	}
	if isConditionError(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if slices.ContainsFunc(other.Status.Runtimes, func(rt multicavaxv1alpha1.BridgeRuntime) bool { return rt.Profile == p.Name }) {
		return true, nil
	}
	if other.Spec.Managed == nil {
		return false, nil
	}
	runtimes, err := r.listMulticaRuntimes(ctx, &other)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(runtimes, func(obj unstructured.Unstructured) bool {
		return metav1.IsControlledBy(&obj, &other) && obj.GetDeletionTimestamp() == nil && obj.GetAnnotations()[profileAnnotation] == p.Name
	}), nil
}
