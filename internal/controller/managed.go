package controller

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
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

// operatorMissing reports a multica-operator.dev kind whose CRD is not
// installed.
func operatorMissing(field string, gvk schema.GroupVersionKind) error {
	return conditionErrorf(multicavaxv1alpha1.ReasonMulticaOperatorMissing,
		"%s: the %s %s CRD is not installed; install multica-operator", field, gvk.Group, gvk.Kind)
}

// getMulticaObject reads a multica-operator.dev object. A missing object is
// reported with notFoundReason.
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

// managedConnection resolves spec.managed: the MulticaToken's Secret, the
// server URL of its MulticaServer (directly or through its
// MulticaServiceAccount), and the refs each MulticaRuntime copies.
func (r *MulticaAXBridgeReconciler) managedConnection(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*connection, error) {
	const field = "spec.managed.tokenRef"
	name := br.Spec.Managed.TokenRef.Name
	token, err := getMulticaObject(ctx, r.Client, multicaTokenGVK, br.Namespace, name, field, multicavaxv1alpha1.ReasonTokenUnavailable)
	if err != nil {
		return nil, err
	}
	secretName, _, _ := unstructured.NestedString(token.Object, "spec", "secretName")
	refs := map[string]any{}
	var serverName string
	if account, ok, _ := unstructured.NestedMap(token.Object, "spec", "accountRef"); ok {
		refs["accountRef"] = account
		accountName, _ := account["name"].(string)
		sa, err := getMulticaObject(ctx, r.Client, multicaServiceAccountGVK, br.Namespace, accountName,
			fmt.Sprintf("%s: MulticaToken %q spec.accountRef", field, name), multicavaxv1alpha1.ReasonTokenUnavailable)
		if err != nil {
			return nil, err
		}
		serverName, _, _ = unstructured.NestedString(sa.Object, "spec", "serverRef", "name")
	} else {
		server, ok, _ := unstructured.NestedMap(token.Object, "spec", "serverRef")
		if !ok {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%s: MulticaToken %q has neither serverRef nor accountRef", field, name)
		}
		workspace, ok, _ := unstructured.NestedMap(token.Object, "spec", "workspaceRef")
		if !ok {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
				"%s: MulticaToken %q has serverRef but no workspaceRef; the bridge needs the workspace ID it writes to the Secret", field, name)
		}
		refs["serverRef"], refs["workspaceRef"] = server, workspace
		serverName, _ = server["name"].(string)
	}
	server, err := getMulticaObject(ctx, r.Client, multicaServerGVK, br.Namespace, serverName,
		fmt.Sprintf("%s: MulticaToken %q server", field, name), multicavaxv1alpha1.ReasonTokenUnavailable)
	if err != nil {
		return nil, err
	}
	url, _, _ := unstructured.NestedString(server.Object, "status", "publicURL")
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

// multicaRuntimeName names the MulticaRuntime of a bridge's profile.
func multicaRuntimeName(bridge, profile string) string {
	return bridge + "-" + profile
}

// maxCustomNameRunes is the MulticaRuntime CRD's limit on spec.customName.
const maxCustomNameRunes = 100

// customName is the runtime's name within maxCustomNameRunes, cutting the
// profile out of a default name first.
func customName(n nativeRuntime) string {
	name := []rune(n.Name)
	if len(name) <= maxCustomNameRunes {
		return n.Name
	}
	if head, ok := strings.CutSuffix(n.Name, n.Profile+")"); ok {
		if keep := maxCustomNameRunes - utf8.RuneCountInString(head) - 1; keep > 0 {
			return head + string([]rune(n.Profile)[:keep]) + ")"
		}
	}
	return string(name[:maxCustomNameRunes])
}

// runtimeUnregistered reports a MulticaRuntime whose Ready reason is
// RuntimeNotRegistered: multica-operator keeps the stale runtime ID then.
func runtimeUnregistered(obj *unstructured.Unstructured) bool {
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, c := range conditions {
		cond, _ := c.(map[string]any)
		if cond["type"] == "Ready" {
			return cond["reason"] == "RuntimeNotRegistered"
		}
	}
	return false
}

// optionalRuntimeKeys are the MulticaRuntime spec keys ensureMulticaRuntimes
// sets only sometimes: the connection refs and visibility.
var optionalRuntimeKeys = []string{"serverRef", "accountRef", "workspaceRef", "visibility"}

// mergeRuntimeSpec writes the keys of owned into obj's spec, dropping
// optional keys the bridge no longer sets, and leaves every other key as it
// is.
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

// replaceStaleRuntime deletes the bridge's MulticaRuntime named like obj when
// its immutable refs differ from owned's, so ensureOwned can create it again.
// deletionPolicy Orphan keeps the Multica runtime, which multica-operator
// finds again by match. It reports whether the old MulticaRuntime is still
// terminating.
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
		uid := cur.GetUID()
		if err := r.Delete(ctx, cur, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
			return false, fmt.Errorf("delete MulticaRuntime %q to change its refs: %w", cur.GetName(), err)
		}
		if err := r.Get(ctx, client.ObjectKeyFromObject(obj), cur); apierrors.IsNotFound(err) {
			return false, nil
		} else if err != nil {
			return false, err
		}
	}
	return true, nil
}

// ensureMulticaRuntimes declares a MulticaRuntime per runtime the worker
// registers, deletes those of profiles no longer listed, and returns the
// runtimes whose MulticaRuntime has found them.
func (r *MulticaAXBridgeReconciler) ensureMulticaRuntimes(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, conn *connection, render *workerRender) ([]multicavaxv1alpha1.BridgeRuntime, error) {
	const field = "spec.managed"
	want := map[string]bool{}
	var found []multicavaxv1alpha1.BridgeRuntime
	for _, n := range render.Runtimes {
		spec := runtime.DeepCopyJSON(conn.RuntimeRefs)
		spec["match"] = map[string]any{"daemonID": n.DaemonID, "provider": n.Provider}
		spec["customName"] = customName(n)
		spec["deletionPolicy"] = "Orphan"
		if v := br.Spec.Managed.Visibility; v != "" {
			spec["visibility"] = string(v)
		}
		obj := newUnstructured(multicaRuntimeGVK)
		obj.SetName(multicaRuntimeName(br.Name, n.Profile))
		obj.SetNamespace(br.Namespace)
		want[obj.GetName()] = true
		terminating, err := r.replaceStaleRuntime(ctx, br, obj, spec)
		if err == nil && terminating {
			continue
		}
		if err == nil {
			err = r.ensureOwned(ctx, br, obj, workerConflict("MulticaRuntime", obj), func() { mergeRuntimeSpec(obj, spec) })
		}
		switch {
		case meta.IsNoMatchError(err):
			return nil, operatorMissing(field, multicaRuntimeGVK)
		case apierrors.IsInvalid(err):
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "MulticaRuntime %s/%s rejected the bridge's spec: %v",
				obj.GetNamespace(), obj.GetName(), err)
		case err != nil:
			return nil, err
		}
		id, _, _ := unstructured.NestedString(obj.Object, "status", "runtimeID")
		daemonID, _, _ := unstructured.NestedString(obj.Object, "status", "daemonID")
		provider, _, _ := unstructured.NestedString(obj.Object, "status", "provider")
		if id != "" && daemonID == n.DaemonID && provider == n.Provider && !runtimeUnregistered(obj) {
			found = append(found, multicavaxv1alpha1.BridgeRuntime{Profile: n.Profile, RuntimeID: id, Provider: n.Provider})
		}
	}

	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(multicaOperatorVersion.WithKind("MulticaRuntimeList"))
	if err := r.List(ctx, list, client.InNamespace(br.Namespace), client.MatchingLabels{bridgeLabel: br.Name}); err != nil {
		return nil, fmt.Errorf("list MulticaRuntimes: %w", err)
	}
	for i := range list.Items {
		obj := &list.Items[i]
		if want[obj.GetName()] || !metav1.IsControlledBy(obj, br) {
			continue
		}
		if err := r.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
			return nil, fmt.Errorf("delete MulticaRuntime %q: %w", obj.GetName(), err)
		}
	}
	return found, nil
}
