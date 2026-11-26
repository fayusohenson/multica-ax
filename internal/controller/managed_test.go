package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// managedBridge is testBridge connected through MulticaToken "bridge".
func managedBridge(mutate ...func(*multicavaxv1alpha1.MulticaAXBridge)) *multicavaxv1alpha1.MulticaAXBridge {
	return testBridge(append([]func(*multicavaxv1alpha1.MulticaAXBridge){func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Standalone = nil
		br.Spec.Managed = &multicavaxv1alpha1.ManagedConnection{TokenRef: multicavaxv1alpha1.LocalObjectReference{Name: "bridge"}}
		br.Status = multicavaxv1alpha1.MulticaAXBridgeStatus{}
	}}, mutate...)...)
}

// managedObjects are a MulticaToken "bridge" for server "multica", the
// server with its public URL, and the token Secret.
func managedObjects() []client.Object {
	token := testMulticaObject(multicaTokenGVK, "bridge", map[string]any{
		"serverRef":    map[string]any{"name": "multica"},
		"workspaceRef": map[string]any{"name": "demo"},
		"name":         "bridge",
		"secretName":   "bridge-token",
	})
	return []client.Object{token, testServer("https://multica.managed.example"),
		testSecret("bridge-token", map[string]string{"token": "managed-pat", "workspaceID": "ws-managed"})}
}

func testServer(publicURL string) *unstructured.Unstructured {
	server := testMulticaObject(multicaServerGVK, "multica", map[string]any{})
	if publicURL != "" {
		server.Object["status"] = map[string]any{"publicURL": publicURL}
	}
	return server
}

func multicaRuntime(t *testing.T, c client.Client, name string) *unstructured.Unstructured {
	t.Helper()
	u := newUnstructured(multicaRuntimeGVK)
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: name}, u))
	return u
}

// setRuntimeStatus reports what multica-operator found for a MulticaRuntime.
func setRuntimeStatus(t *testing.T, c client.Client, name, runtimeID, daemonID, provider string) {
	t.Helper()
	u := multicaRuntime(t, c, name)
	u.Object["status"] = map[string]any{"runtimeID": runtimeID, "daemonID": daemonID, "provider": provider}
	require.NoError(t, c.Update(context.Background(), u))
}

func claudeProfile(name string) *multicavaxv1alpha1.MulticaAXProfile {
	return testProfileCR(name, func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.Harness = multicavaxv1alpha1.HarnessClaudeCode
		p.Spec.ModelProvider = "anthropic"
		p.Spec.MCPCredentials = nil
		p.Spec.MCPServers = nil
	})
}

func TestManagedBridge(t *testing.T) {
	ctx := context.Background()
	br := managedBridge(withProfiles("main", "claude"), func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Managed.Visibility = multicavaxv1alpha1.RuntimeVisibilityPrivate
		br.Spec.RuntimeIDsConfigMap = &multicavaxv1alpha1.RuntimeIDsConfigMap{Name: "runtime-ids"}
	})
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"), claudeProfile("claude"))...)
	r.NewRuntimeAPI = func(string, string) RuntimeAPI {
		t.Fatal("a managed bridge must not call the Multica API")
		return nil
	}
	readyWorker(t, r, c, br)

	env := workerEnv(t, c, br)
	require.Equal(t, "https://multica.managed.example", env["MULTICA_SERVER_URL"].Value)
	require.Equal(t, "bridge-token/token", env[tokenEnvName].ValueFrom.SecretKeyRef.Name+"/"+env[tokenEnvName].ValueFrom.SecretKeyRef.Key)
	require.Equal(t, "ws-managed", env["MULTICA_WORKSPACE_ID"].Value)
	require.Equal(t, "ws-managed", currentBridge(t, c, br).Status.WorkspaceID)

	mainDaemon := multicaclient.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main")
	claudeDaemon := multicaclient.NativeDaemonID("ws-managed", config.DefaultBridgeName, "claude")
	mrt := multicaRuntime(t, c, "workspace-1-main")
	require.Equal(t, map[string]any{
		"serverRef":      map[string]any{"name": "multica"},
		"workspaceRef":   map[string]any{"name": "demo"},
		"match":          map[string]any{"daemonID": mainDaemon, "provider": "opencode"},
		"customName":     "OpenCode (AX, main)",
		"visibility":     "Private",
		"deletionPolicy": "Orphan",
	}, mrt.Object["spec"])
	requireOwner(t, br, mrt.GetOwnerReferences())
	require.Equal(t, br.Name, mrt.GetLabels()[bridgeLabel])
	require.Equal(t, "Claude Code (AX, claude)", multicaRuntime(t, c, "workspace-1-claude").Object["spec"].(map[string]any)["customName"])

	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "(0 of 2 known)")

	setRuntimeStatus(t, c, "workspace-1-main", "rt-main", mainDaemon, "opencode")
	setRuntimeStatus(t, c, "workspace-1-claude", "rt-stale", "another-daemon", "claude")
	reconcileOK(t, r, br)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{{Profile: "main", RuntimeID: "rt-main", Provider: "opencode"}},
		currentBridge(t, c, br).Status.Runtimes, "a MulticaRuntime that found another runtime does not count")

	setRuntimeStatus(t, c, "workspace-1-claude", "rt-claude", claudeDaemon, "claude")
	u := multicaRuntime(t, c, "workspace-1-claude")
	u.Object["status"].(map[string]any)["conditions"] = []any{map[string]any{"type": "Ready", "status": "False", "reason": "RuntimeNotRegistered"}}
	require.NoError(t, c.Update(ctx, u))
	reconcileOK(t, r, br)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{{Profile: "main", RuntimeID: "rt-main", Provider: "opencode"}},
		currentBridge(t, c, br).Status.Runtimes, "the stale ID of an unregistered runtime does not count")

	setRuntimeStatus(t, c, "workspace-1-claude", "rt-claude", claudeDaemon, "claude")
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{
		{Profile: "claude", RuntimeID: "rt-claude", Provider: "claude"},
		{Profile: "main", RuntimeID: "rt-main", Provider: "opencode"},
	}, currentBridge(t, c, br).Status.Runtimes)
	var ids corev1.ConfigMap
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}, &ids))
	require.Equal(t, map[string]string{"claude": "rt-claude", "main": "rt-main"}, ids.Data)

	updateObject(t, c, br, func() { withProfiles("main")(br) })
	reconcileOK(t, r, br)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "workspace-1-claude"}, newUnstructured(multicaRuntimeGVK))
	require.True(t, apierrors.IsNotFound(err), "the MulticaRuntime of a profile no longer listed is deleted")
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{{Profile: "main", RuntimeID: "rt-main", Provider: "opencode"}}, currentBridge(t, c, br).Status.Runtimes)

	foreign := testMulticaObject(multicaRuntimeGVK, "workspace-1-claude", map[string]any{"runtimeID": "theirs"})
	require.NoError(t, c.Create(ctx, foreign))
	updateObject(t, c, br, func() { withProfiles("main", "claude")(br) })
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"MulticaRuntime "+testNamespace+"/workspace-1-claude exists and is not managed by this MulticaAXBridge")
	require.Equal(t, map[string]any{"runtimeID": "theirs"}, multicaRuntime(t, c, "workspace-1-claude").Object["spec"], "a MulticaRuntime the bridge does not own is left alone")
}

// A MulticaRuntime spec key the bridge does not own survives its reconcile,
// and owned keys that already match write nothing.
func TestManagedRuntimeKeepsForeignSpecKeys(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	mrt := multicaRuntime(t, c, "workspace-1-main")
	updateObject(t, c, mrt, func() { mrt.Object["spec"].(map[string]any)["description"] = "set by someone else" })

	updates := 0
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetObjectKind().GroupVersionKind() == multicaRuntimeGVK {
				updates++
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	reconcileOK(t, r, br)

	require.Zero(t, updates, "an unchanged MulticaRuntime is not updated")
	spec := multicaRuntime(t, c, "workspace-1-main").Object["spec"].(map[string]any)
	require.Equal(t, "set by someone else", spec["description"])
	require.Equal(t, "Orphan", spec["deletionPolicy"])
}

// Unsetting managed.visibility removes it from the MulticaRuntime, leaving it
// to Multica again, and keeps foreign keys.
func TestManagedVisibilityUnset(t *testing.T) {
	br := managedBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Managed.Visibility = multicavaxv1alpha1.RuntimeVisibilityPrivate
	})
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	mrt := multicaRuntime(t, c, "workspace-1-main")
	require.Equal(t, "Private", mrt.Object["spec"].(map[string]any)["visibility"])
	updateObject(t, c, mrt, func() { mrt.Object["spec"].(map[string]any)["description"] = "set by someone else" })

	updateObject(t, c, br, func() { br.Spec.Managed.Visibility = "" })
	reconcileOK(t, r, br)
	spec := multicaRuntime(t, c, "workspace-1-main").Object["spec"].(map[string]any)
	require.NotContains(t, spec, "visibility")
	require.Equal(t, "set by someone else", spec["description"])
}

// A loopback publicURL works for a local client but not from the bridge pod.
func TestManagedLoopbackServerURL(t *testing.T) {
	objs := managedObjects()
	objs[1] = testServer("http://localhost:8080")
	br := managedBridge()
	r, c := newTestReconciler(t, append(objs, br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message
	require.Contains(t, msg, "MulticaServer multica status.publicURL")
	require.Contains(t, msg, "the bridge runs in a pod")
	var deps appsv1.DeploymentList
	require.NoError(t, c.List(context.Background(), &deps, client.InNamespace(testNamespace)))
	require.Empty(t, deps.Items)
}

// A token for a MulticaServiceAccount names no workspace: each MulticaRuntime
// gets the accountRef, and the server comes from the account.
func TestManagedAccountToken(t *testing.T) {
	token := testMulticaObject(multicaTokenGVK, "bridge", map[string]any{
		"accountRef": map[string]any{"name": "runner"},
		"name":       "bridge",
		"secretName": "bridge-token",
	})
	account := testMulticaObject(multicaServiceAccountGVK, "runner", map[string]any{
		"serverRef":    map[string]any{"name": "multica"},
		"workspaceRef": map[string]any{"name": "demo"},
	})
	br := managedBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), token, account, testServer("https://multica.managed.example"),
		testSecret("bridge-token", map[string]string{"token": "managed-pat", "workspaceID": "ws-managed"}))
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
	require.Equal(t, "https://multica.managed.example", workerEnv(t, c, br)["MULTICA_SERVER_URL"].Value)
	spec := multicaRuntime(t, c, "workspace-1-main").Object["spec"].(map[string]any)
	require.Equal(t, map[string]any{"name": "runner"}, spec["accountRef"])
	require.NotContains(t, spec, "serverRef")
	require.NotContains(t, spec, "workspaceRef")
	require.NotContains(t, spec, "visibility", "unset leaves the visibility to Multica")
}

// immutableRefs makes a MulticaRuntime update that changes serverRef,
// accountRef or workspaceRef fail like multica-operator's CEL rules, and
// counts the MulticaRuntime writes.
func immutableRefs(t *testing.T, c client.Client, writes map[string]int) client.Client {
	t.Helper()
	isRuntime := func(obj client.Object) bool { return obj.GetObjectKind().GroupVersionKind() == multicaRuntimeGVK }
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if isRuntime(obj) {
				writes["create"]++
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if !isRuntime(obj) {
				return c.Update(ctx, obj, opts...)
			}
			writes["update"]++
			old := newUnstructured(multicaRuntimeGVK)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), old))
			oldSpec, newSpec := old.Object["spec"].(map[string]any), obj.(*unstructured.Unstructured).Object["spec"].(map[string]any)
			for _, k := range immutableRuntimeKeys {
				if !equality.Semantic.DeepEqual(oldSpec[k], newSpec[k]) {
					return apierrors.NewInvalid(multicaRuntimeGVK.GroupKind(), obj.GetName(), field.ErrorList{
						field.Invalid(field.NewPath("spec"), newSpec[k], k+" is immutable; recreate the resource"),
					})
				}
			}
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if isRuntime(obj) {
				writes["delete"]++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
}

// accountToken repoints MulticaToken "bridge" at MulticaServiceAccount
// "runner", which it creates.
func accountToken(t *testing.T, c client.Client) {
	t.Helper()
	account := testMulticaObject(multicaServiceAccountGVK, "runner", map[string]any{
		"serverRef":    map[string]any{"name": "multica"},
		"workspaceRef": map[string]any{"name": "demo"},
	})
	require.NoError(t, c.Create(context.Background(), account))
	token := newUnstructured(multicaTokenGVK)
	token.SetNamespace(testNamespace)
	token.SetName("bridge")
	updateObject(t, c, token, func() {
		token.Object["spec"] = map[string]any{"accountRef": map[string]any{"name": "runner"}, "name": "bridge", "secretName": "bridge-token"}
	})
}

// multica-operator rejects changes to a MulticaRuntime's refs, so a token
// repointed from a server to an account recreates the MulticaRuntime.
func TestManagedRuntimeRefsChange(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)

	writes := map[string]int{}
	r.Client = immutableRefs(t, c, writes)
	accountToken(t, c)
	reconcileOK(t, r, br)

	require.Equal(t, map[string]int{"delete": 1, "create": 1}, writes)
	mrt := multicaRuntime(t, c, "workspace-1-main")
	spec := mrt.Object["spec"].(map[string]any)
	require.Equal(t, map[string]any{"name": "runner"}, spec["accountRef"])
	require.NotContains(t, spec, "serverRef")
	require.Equal(t, "Orphan", spec["deletionPolicy"])
	requireOwner(t, br, mrt.GetOwnerReferences())

	clear(writes)
	updateObject(t, c, br, func() { br.Spec.Managed.Visibility = multicavaxv1alpha1.RuntimeVisibilityPrivate })
	reconcileOK(t, r, br)
	require.Equal(t, map[string]int{"update": 1}, writes, "unchanged refs update in place")
}

// A MulticaRuntime kept by multica-operator's finalizer is created again
// only once it is gone.
func TestManagedRuntimeRefsChangeWaitsForDeletion(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	mrt := multicaRuntime(t, c, "workspace-1-main")
	updateObject(t, c, mrt, func() { mrt.SetFinalizers([]string{"multica-operator.dev/runtime"}) })
	setRuntimeStatus(t, c, "workspace-1-main", "rt-main", multicaclient.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main"), "opencode")

	writes := map[string]int{}
	r.Client = immutableRefs(t, c, writes)
	accountToken(t, c)
	reconcileOK(t, r, br)
	reconcileOK(t, r, br)
	require.Equal(t, map[string]int{"delete": 1}, writes)
	require.NotNil(t, multicaRuntime(t, c, "workspace-1-main").GetDeletionTimestamp())
	require.Empty(t, currentBridge(t, c, br).Status.Runtimes, "a terminating MulticaRuntime does not count")

	updateObject(t, c, mrt, func() { mrt.SetFinalizers(nil) })
	reconcileOK(t, r, br)
	require.Equal(t, map[string]int{"delete": 1, "create": 1}, writes)
	spec := multicaRuntime(t, c, "workspace-1-main").Object["spec"].(map[string]any)
	require.Equal(t, map[string]any{"name": "runner"}, spec["accountRef"])
}

// An update multica-operator rejects shows on the bridge's Ready condition.
func TestManagedRuntimeInvalid(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetObjectKind().GroupVersionKind() == multicaRuntimeGVK {
				return apierrors.NewInvalid(multicaRuntimeGVK.GroupKind(), obj.GetName(), field.ErrorList{
					field.Invalid(field.NewPath("spec", "visibility"), "Private", "not allowed"),
				})
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	updateObject(t, c, br, func() { br.Spec.Managed.Visibility = multicavaxv1alpha1.RuntimeVisibilityPrivate })
	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message
	require.Contains(t, msg, "MulticaRuntime "+testNamespace+"/workspace-1-main rejected the bridge's spec")
	require.Contains(t, msg, "not allowed")
}

func TestManagedWaiting(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	waiting := func(reason, msg string) {
		t.Helper()
		res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, reason).Message, msg)
		if slices.Contains(waitingReasons, reason) {
			require.Equal(t, registrationPoll, res.RequeueAfter)
		}
	}

	waiting(multicavaxv1alpha1.ReasonTokenUnavailable, `spec.managed.tokenRef: MulticaToken "bridge" not found`)
	token := testMulticaObject(multicaTokenGVK, "bridge", map[string]any{"serverRef": map[string]any{"name": "multica"}, "secretName": "bridge-token"})
	require.NoError(t, c.Create(ctx, token))
	waiting(multicavaxv1alpha1.ReasonInvalidSpec, "has serverRef but no workspaceRef")
	updateObject(t, c, token, func() { token.Object["spec"].(map[string]any)["workspaceRef"] = map[string]any{"workspaceID": "ws-x"} })
	waiting(multicavaxv1alpha1.ReasonTokenUnavailable, `MulticaServer "multica" not found`)
	server := testServer("")
	require.NoError(t, c.Create(ctx, server))
	waiting(multicavaxv1alpha1.ReasonTokenUnresolved, `MulticaServer "multica" has no status.publicURL yet`)
	updateObject(t, c, server, func() { server.Object["status"] = map[string]any{"publicURL": "https://multica.managed.example"} })
	waiting(multicavaxv1alpha1.ReasonSecretUnavailable, `MulticaToken bridge spec.secretName): Secret "bridge-token" not found`)
	require.NoError(t, c.Create(ctx, testSecret("bridge-token", map[string]string{"token": "managed-pat", "workspaceID": "ws-x"})))
	waiting(multicavaxv1alpha1.ReasonPending, "0/1 replicas ready")
}

// withMissingKinds makes the multica-operator.dev kinds named fail as if
// their CRDs were not installed.
func withMissingKinds(t *testing.T, c client.Client, kinds ...string) client.Client {
	t.Helper()
	missing := func(obj runtime.Object) error {
		gvk := obj.GetObjectKind().GroupVersionKind()
		if gvk.Group == multicaOperatorVersion.Group && slices.Contains(kinds, strings.TrimSuffix(gvk.Kind, "List")) {
			return &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
		}
		return nil
	}
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := missing(obj); err != nil {
				return err
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := missing(list); err != nil {
				return err
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := missing(obj); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
	})
}

func TestMulticaOperatorMissing(t *testing.T) {
	t.Run("no multica-operator", func(t *testing.T) {
		br := managedBridge()
		r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
		r.Client = withMissingKinds(t, c, "MulticaToken", "MulticaServer", "MulticaRuntime")
		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		require.Equal(t, registrationPoll, res.RequeueAfter)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonMulticaOperatorMissing).Message,
			"the multica-operator.dev MulticaToken CRD is not installed")
	})
	t.Run("no MulticaRuntime CRD", func(t *testing.T) {
		br := managedBridge()
		r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
		r.Client = withMissingKinds(t, c, "MulticaRuntime")
		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		require.Equal(t, registrationPoll, res.RequeueAfter)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonMulticaOperatorMissing).Message,
			"spec.managed: the multica-operator.dev MulticaRuntime CRD is not installed")
		workerDeployment(t, c, br)
	})
}

// A long profile name is cut from the default runtime name so the
// MulticaRuntime's customName stays within the CRD's limit.
func TestCustomName(t *testing.T) {
	long := strings.Repeat("p", 120)
	got := customName(nativeRuntime{NativeRuntime: multicaclient.NativeRuntime{Profile: long, Name: "Claude Code (AX, " + long + ")"}})
	require.Equal(t, maxCustomNameRunes, utf8.RuneCountInString(got))
	require.Equal(t, "Claude Code (AX, "+long[:82]+")", got)

	custom := strings.Repeat("ü", 150)
	require.Equal(t, strings.Repeat("ü", maxCustomNameRunes), customName(nativeRuntime{NativeRuntime: multicaclient.NativeRuntime{Profile: "p", Name: custom}}))
	require.Equal(t, "OpenCode (AX, main)", customName(nativeRuntime{NativeRuntime: multicaclient.NativeRuntime{Profile: "main", Name: "OpenCode (AX, main)"}}))
}
