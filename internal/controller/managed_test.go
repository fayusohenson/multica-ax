package controller

import (
	"context"
	"slices"
	"strings"
	"testing"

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
	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/identity"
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

// claudeProfile runs only Claude Code, on endpoint "anthropic".
func claudeProfile(name string) *multicavaxv1alpha1.MulticaAXProfile {
	return testProfileCR(name, func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.ModelEndpoints = []multicavaxv1alpha1.LocalObjectReference{{Name: "anthropic"}}
		p.Spec.Harnesses = []multicavaxv1alpha1.Harness{multicavaxv1alpha1.HarnessClaudeCode}
		p.Spec.DefaultModel = ""
		p.Spec.AgentConfig = nil
		p.Spec.MCPCredentials = nil
		p.Spec.MCPServers = nil
	})
}

var (
	mainRuntime       = multicaRuntimeName("workspace-1", "main", agentapi.HarnessOpenCode)
	mainClaudeRuntime = multicaRuntimeName("workspace-1", "main", agentapi.HarnessClaudeCode)
	claudeRuntime     = multicaRuntimeName("workspace-1", "claude", agentapi.HarnessClaudeCode)
)

func TestManagedBridge(t *testing.T) {
	ctx := context.Background()
	br := managedBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Visibility = multicavaxv1alpha1.VisibilityPrivate
		br.Spec.RuntimeIDsConfigMap = &multicavaxv1alpha1.RuntimeIDsConfigMap{Name: "runtime-ids"}
	})
	claude := claudeProfile("claude")
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"), claude, anthropicEndpointCR("anthropic"))...)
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

	mainDaemon := identity.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main")
	claudeDaemon := identity.NativeDaemonID("ws-managed", config.DefaultBridgeName, "claude")
	mrt := multicaRuntime(t, c, mainRuntime)
	require.Equal(t, map[string]any{
		"serverRef":      map[string]any{"name": "multica"},
		"workspaceRef":   map[string]any{"name": "demo"},
		"match":          map[string]any{"daemonID": mainDaemon, "provider": "opencode"},
		"visibility":     "Private",
		"deletionPolicy": "Delete",
	}, mrt.Object["spec"], "a new MulticaRuntime leaves the name to Multica")
	requireOwner(t, br, mrt.GetOwnerReferences())
	require.Equal(t, br.Name, mrt.GetLabels()[bridgeLabel])
	require.Equal(t, map[string]string{profileAnnotation: "main", harnessAnnotation: "opencode"}, mrt.GetAnnotations())
	require.Equal(t, map[string]any{"daemonID": claudeDaemon, "provider": "claude"}, multicaRuntime(t, c, claudeRuntime).Object["spec"].(map[string]any)["match"])

	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "(0 of 2 known)")

	setRuntimeStatus(t, c, mainRuntime, "rt-main", mainDaemon, "opencode")
	setRuntimeStatus(t, c, claudeRuntime, "rt-stale", "another-daemon", "claude")
	reconcileOK(t, r, br)
	mainEntry := multicavaxv1alpha1.BridgeRuntime{Profile: "main", Harness: multicavaxv1alpha1.HarnessOpenCode, RuntimeID: "rt-main", Provider: "opencode"}
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{mainEntry},
		currentBridge(t, c, br).Status.Runtimes, "a MulticaRuntime that found another runtime does not count")

	setRuntimeStatus(t, c, claudeRuntime, "rt-claude", claudeDaemon, "claude")
	u := multicaRuntime(t, c, claudeRuntime)
	u.Object["status"].(map[string]any)["conditions"] = []any{map[string]any{"type": "Ready", "status": "False", "reason": "RuntimeNotRegistered"}}
	require.NoError(t, c.Update(ctx, u))
	reconcileOK(t, r, br)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{mainEntry},
		currentBridge(t, c, br).Status.Runtimes, "the stale ID of an unregistered runtime does not count")

	setRuntimeStatus(t, c, claudeRuntime, "rt-claude", claudeDaemon, "claude")
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{
		{Profile: "claude", Harness: multicavaxv1alpha1.HarnessClaudeCode, RuntimeID: "rt-claude", Provider: "claude"},
		mainEntry,
	}, currentBridge(t, c, br).Status.Runtimes)
	var ids corev1.ConfigMap
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}, &ids))
	require.Equal(t, map[string]string{"claude.claude-code": "rt-claude", "main.opencode": "rt-main"}, ids.Data)

	// A profile that is not Accepted keeps its MulticaRuntimes and runtime IDs.
	updateObject(t, c, claude, func() { claude.Spec.TaskImage = "ghcr.io/x/actor:latest" })
	reconcileOK(t, r, br)
	multicaRuntime(t, c, claudeRuntime)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady).Message, "claude (InvalidSpec)")
	require.Len(t, currentBridge(t, c, br).Status.Runtimes, 2)
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}, &ids))
	require.Contains(t, ids.Data, "claude.claude-code")

	// So does one retargeted to a missing bridge (a typo).
	updateObject(t, c, claude, func() { claude.Spec.TaskImage, claude.Spec.BridgeRef.Name = "", "elsewhere" })
	reconcileOK(t, r, br)
	multicaRuntime(t, c, claudeRuntime)
	require.Len(t, currentBridge(t, c, br).Status.Runtimes, 2)
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}, &ids))
	require.Contains(t, ids.Data, "claude.claude-code")

	// So does one retargeted to a bridge that cannot serve it yet.
	elsewhere := testBridge(func(b *multicavaxv1alpha1.MulticaAXBridge) {
		b.Name, b.UID, b.Spec.BridgeClassName = "elsewhere", "elsewhere-uid", "missing"
	})
	require.NoError(t, c.Create(ctx, elsewhere))
	reconcileOK(t, r, br)
	multicaRuntime(t, c, claudeRuntime)
	updateObject(t, c, elsewhere, func() { elsewhere.Spec.BridgeClassName = testClassName })
	reconcileOK(t, r, br)
	multicaRuntime(t, c, claudeRuntime)

	// It loses them once that bridge serves it.
	elsewhere.Status.Runtimes = []multicavaxv1alpha1.BridgeRuntime{{Profile: "claude", Harness: multicavaxv1alpha1.HarnessClaudeCode, RuntimeID: "rt-new", Provider: "claude"}}
	require.NoError(t, c.Status().Update(ctx, elsewhere))
	reconcileOK(t, r, br)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: claudeRuntime}, newUnstructured(multicaRuntimeGVK))
	require.True(t, apierrors.IsNotFound(err), "the MulticaRuntime of a profile another bridge serves is deleted")
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{mainEntry}, currentBridge(t, c, br).Status.Runtimes)

	foreign := testMulticaObject(multicaRuntimeGVK, claudeRuntime, map[string]any{"runtimeID": "theirs"})
	require.NoError(t, c.Create(ctx, foreign))
	updateObject(t, c, claude, func() { claude.Spec.BridgeRef.Name = br.Name })
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"MulticaRuntime "+testNamespace+"/"+claudeRuntime+" exists and is not managed by this MulticaAXBridge")
	require.Equal(t, map[string]any{"runtimeID": "theirs"}, multicaRuntime(t, c, claudeRuntime).Object["spec"], "a MulticaRuntime the bridge does not own is left alone")
}

// Removing a harness from spec.harnesses deletes its MulticaRuntime and runtime.
func TestManagedHarnessRemoved(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	both := testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.ModelEndpoints = []multicavaxv1alpha1.LocalObjectReference{{Name: "anthropic"}}
		p.Spec.DefaultModel = ""
		p.Spec.Harnesses = []multicavaxv1alpha1.Harness{multicavaxv1alpha1.HarnessOpenCode, multicavaxv1alpha1.HarnessClaudeCode}
	})
	r, c := newTestReconciler(t, append(managedObjects(), br, both, anthropicEndpointCR("anthropic"))...)
	reconcileOK(t, r, br)
	multicaRuntime(t, c, mainRuntime)
	multicaRuntime(t, c, mainClaudeRuntime)

	writes := map[string]int{}
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			writes["patch"]++
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	updateObject(t, c, both, func() { both.Spec.Harnesses = []multicavaxv1alpha1.Harness{multicavaxv1alpha1.HarnessOpenCode} })
	reconcileOK(t, r, br)
	multicaRuntime(t, c, mainRuntime)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: mainClaudeRuntime}, newUnstructured(multicaRuntimeGVK))
	require.True(t, apierrors.IsNotFound(err))
	require.Zero(t, writes["patch"], "an explicitly removed harness is deleted with its runtime")
}

// A harness dropped by an endpoint edit is orphaned, leaving its runtime offline.
func TestManagedImplicitHarnessDropped(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	both := testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.ModelEndpoints = []multicavaxv1alpha1.LocalObjectReference{{Name: "anthropic"}}
		p.Spec.DefaultModel = ""
	})
	endpoint := anthropicEndpointCR("anthropic")
	r, c := newTestReconciler(t, append(managedObjects(), br, both, endpoint)...)
	reconcileOK(t, r, br)
	multicaRuntime(t, c, mainClaudeRuntime)

	writes := map[string]int{}
	r.Client = immutableRefs(t, c, writes)
	updateObject(t, c, endpoint, func() {
		endpoint.Spec.Type, endpoint.Spec.BaseURL = multicavaxv1alpha1.ModelEndpointOpenAIChat, "https://anthropic.example.com/v1"
	})
	reconcileOK(t, r, br)
	multicaRuntime(t, c, mainRuntime)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: mainClaudeRuntime}, newUnstructured(multicaRuntimeGVK))
	require.True(t, apierrors.IsNotFound(err))
	require.Equal(t, map[string]int{"patch": 1, "delete": 1}, writes)
}

// A MulticaRuntime spec key the bridge does not own survives its reconcile,
// and owned keys that already match write nothing.
func TestManagedRuntimeKeepsForeignSpecKeys(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	mrt := multicaRuntime(t, c, mainRuntime)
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
	spec := multicaRuntime(t, c, mainRuntime).Object["spec"].(map[string]any)
	require.Equal(t, "set by someone else", spec["description"])
	require.Equal(t, "Delete", spec["deletionPolicy"])
}

// Unsetting visibility makes the MulticaRuntime Public and keeps foreign keys.
func TestManagedVisibilityUnset(t *testing.T) {
	br := managedBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Visibility = multicavaxv1alpha1.VisibilityPrivate
	})
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	mrt := multicaRuntime(t, c, mainRuntime)
	require.Equal(t, "Private", mrt.Object["spec"].(map[string]any)["visibility"])
	updateObject(t, c, mrt, func() { mrt.Object["spec"].(map[string]any)["description"] = "set by someone else" })

	updateObject(t, c, br, func() { br.Spec.Visibility = "" })
	reconcileOK(t, r, br)
	spec := multicaRuntime(t, c, mainRuntime).Object["spec"].(map[string]any)
	require.Equal(t, "Public", spec["visibility"])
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
	spec := multicaRuntime(t, c, mainRuntime).Object["spec"].(map[string]any)
	require.Equal(t, map[string]any{"name": "runner"}, spec["accountRef"])
	require.NotContains(t, spec, "serverRef")
	require.NotContains(t, spec, "workspaceRef")
	require.Equal(t, "Public", spec["visibility"], "unset is Workspace")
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
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if isRuntime(obj) {
				writes["patch"]++
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if isRuntime(obj) {
				writes["delete"]++
				cur := newUnstructured(multicaRuntimeGVK)
				require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), cur))
				require.Equal(t, "Orphan", cur.Object["spec"].(map[string]any)["deletionPolicy"], "a replaced MulticaRuntime must keep its runtime")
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
// repointed from a server to an account recreates the orphaned MulticaRuntime.
func TestManagedRuntimeRefsChange(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)

	writes := map[string]int{}
	r.Client = immutableRefs(t, c, writes)
	accountToken(t, c)
	reconcileOK(t, r, br)

	require.Equal(t, map[string]int{"patch": 1, "delete": 1, "create": 1}, writes)
	mrt := multicaRuntime(t, c, mainRuntime)
	spec := mrt.Object["spec"].(map[string]any)
	require.Equal(t, map[string]any{"name": "runner"}, spec["accountRef"])
	require.NotContains(t, spec, "serverRef")
	require.Equal(t, "Delete", spec["deletionPolicy"])
	requireOwner(t, br, mrt.GetOwnerReferences())

	clear(writes)
	updateObject(t, c, br, func() { br.Spec.Visibility = multicavaxv1alpha1.VisibilityPrivate })
	reconcileOK(t, r, br)
	require.Equal(t, map[string]int{"update": 1}, writes, "unchanged refs update in place")
}

// A MulticaRuntime kept by multica-operator's finalizer is created again
// only once it is gone.
func TestManagedRuntimeRefsChangeWaitsForDeletion(t *testing.T) {
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	mrt := multicaRuntime(t, c, mainRuntime)
	updateObject(t, c, mrt, func() { mrt.SetFinalizers([]string{"multica-operator.dev/runtime"}) })
	setRuntimeStatus(t, c, mainRuntime, "rt-main", identity.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main"), "opencode")

	writes := map[string]int{}
	r.Client = immutableRefs(t, c, writes)
	accountToken(t, c)
	reconcileOK(t, r, br)
	reconcileOK(t, r, br)
	require.Equal(t, map[string]int{"patch": 1, "delete": 1}, writes)
	require.NotNil(t, multicaRuntime(t, c, mainRuntime).GetDeletionTimestamp())
	require.Empty(t, currentBridge(t, c, br).Status.Runtimes, "a terminating MulticaRuntime does not count")
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"waiting for MulticaRuntime "+mainRuntime+" to finish deleting; it stays InUse while agents are bound")

	mrt = multicaRuntime(t, c, mainRuntime)
	updateObject(t, c, mrt, func() { mrt.SetFinalizers(nil) })
	reconcileOK(t, r, br)
	require.Equal(t, map[string]int{"patch": 1, "delete": 1, "create": 1}, writes)
	spec := multicaRuntime(t, c, mainRuntime).Object["spec"].(map[string]any)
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
	updateObject(t, c, br, func() { br.Spec.Visibility = multicavaxv1alpha1.VisibilityPrivate })
	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message
	require.Contains(t, msg, "MulticaRuntime "+testNamespace+"/"+mainRuntime+" rejected the bridge's spec")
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
		if reason != multicavaxv1alpha1.ReasonPending {
			require.Equal(t, requeueAfter(reason), res.RequeueAfter)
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

func TestMulticaRuntimeName(t *testing.T) {
	require.Equal(t, "workspace-1-main-claude-code-eab45ea5", multicaRuntimeName("workspace-1", "main", "claude-code"))
	require.Equal(t, "b-team-a-opencode-07b3637a", multicaRuntimeName("b", "team.a", "opencode"))
	require.NotEqual(t, multicaRuntimeName("a", "b-c", "opencode"), multicaRuntimeName("a-b", "c", "opencode"))
	long := multicaRuntimeName(strings.Repeat("b", 40), strings.Repeat("p", 40), "claude-code")
	require.Len(t, long, 63)
	require.NotEqual(t, long, multicaRuntimeName(strings.Repeat("b", 40), strings.Repeat("p", 41), "claude-code"))
}

// A MulticaRuntime error keeps the runtime IDs of runtimes it cut short.
func TestManagedRuntimeErrorKeepsRuntimes(t *testing.T) {
	ctx := context.Background()
	br := managedBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.RuntimeIDsConfigMap = &multicavaxv1alpha1.RuntimeIDsConfigMap{Name: "runtime-ids"}
	})
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	readyWorker(t, r, c, br)
	setRuntimeStatus(t, c, mainRuntime, "rt-main", identity.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main"), "opencode")
	reconcileOK(t, r, br)
	require.Len(t, currentBridge(t, c, br).Status.Runtimes, 1)

	r.Client = withMissingKinds(t, c, "MulticaRuntime")
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonMulticaOperatorMissing)
	require.Equal(t, "rt-main", currentBridge(t, c, br).Status.Runtimes[0].RuntimeID)
	var ids corev1.ConfigMap
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}, &ids))
	require.Equal(t, map[string]string{"main.opencode": "rt-main"}, ids.Data)
}

// status.runtimes entries without a harness are dropped.
func TestRuntimesWithoutHarnessDropped(t *testing.T) {
	br := managedBridge()
	main := testProfileCR("main")
	r, c := newTestReconciler(t, append(managedObjects(), br, main)...)
	reconcileOK(t, r, br)
	valid := multicavaxv1alpha1.BridgeRuntime{Profile: "main", Harness: multicavaxv1alpha1.HarnessOpenCode, RuntimeID: "rt-main", Provider: "opencode"}
	cur := currentBridge(t, c, br)
	cur.Status.Runtimes = []multicavaxv1alpha1.BridgeRuntime{{Profile: "main", RuntimeID: "rt-old", Provider: "opencode"}, valid}
	require.NoError(t, c.Status().Update(context.Background(), cur))
	// Not Accepted, so its entries are kept.
	updateObject(t, c, main, func() { main.Spec.ModelEndpoints[0].Name = "typo" })
	reconcileOK(t, r, br)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{valid}, currentBridge(t, c, br).Status.Runtimes)
}

// A bridge without profiles keeps a mistargeted profile's MulticaRuntimes and
// deletes a deleted one's.
func TestManagedNoProfilesKeepsRetargeted(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	main := testProfileCR("main")
	r, c := newTestReconciler(t, append(managedObjects(), br, main)...)
	reconcileOK(t, r, br)
	multicaRuntime(t, c, mainRuntime)

	updateObject(t, c, main, func() { main.Spec.BridgeRef.Name = "typo" })
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonNoProfiles)
	multicaRuntime(t, c, mainRuntime)

	require.NoError(t, c.Delete(ctx, main))
	reconcileOK(t, r, br)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: mainRuntime}, newUnstructured(multicaRuntimeGVK))
	require.True(t, apierrors.IsNotFound(err), "a deleted profile's MulticaRuntime is deleted")
}

// A MulticaRuntime changed since it was orphaned is not deleted.
func TestDeletesOnlyOrphaned(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	reconcileOK(t, r, br)
	accountToken(t, c)
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := cl.Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			cur := obj.DeepCopyObject().(*unstructured.Unstructured)
			require.NoError(t, unstructured.SetNestedField(cur.Object, "Delete", "spec", "deletionPolicy"))
			return cl.Update(ctx, cur)
		},
	})
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.True(t, apierrors.IsConflict(err), "%v", err)
	require.Equal(t, "Delete", multicaRuntime(t, c, mainRuntime).Object["spec"].(map[string]any)["deletionPolicy"])
}
