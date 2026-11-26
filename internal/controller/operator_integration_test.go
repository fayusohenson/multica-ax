package controller

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// fakeRuntimeAPI records the token it was built with and visibility changes.
type fakeRuntimeAPI struct {
	token      string
	runtimes   []RegisteredRuntime
	visibility map[string]string
}

func (f *fakeRuntimeAPI) OwnRuntimes(context.Context, string) ([]RegisteredRuntime, error) {
	return f.runtimes, nil
}

func (f *fakeRuntimeAPI) SetVisibility(_ context.Context, _, id, visibility string) error {
	f.visibility[id] = visibility
	for i := range f.runtimes {
		if f.runtimes[i].ID == id {
			f.runtimes[i].Visibility = visibility
		}
	}
	return nil
}

func readyWorker(t *testing.T, r *MulticaAXBridgeReconciler, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) {
	t.Helper()
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	dep.Status.ReadyReplicas = 1
	require.NoError(t, c.Status().Update(context.Background(), dep))
}

// registeredAs is the runtime the worker registers for profile p of br.
func registeredAs(br *multicavaxv1alpha1.MulticaAXBridge, id, profile, provider, visibility string) RegisteredRuntime {
	return RegisteredRuntime{
		ID:         id,
		DaemonID:   multicaclient.NativeDaemonID(br.Spec.Standalone.WorkspaceID, config.DefaultBridgeName, profile),
		Provider:   provider,
		Visibility: visibility,
	}
}

func TestRuntimeIDsAndVisibility(t *testing.T) {
	br := testBridge(withProfiles("main", "claude"), func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Standalone.Visibility = multicavaxv1alpha1.VisibilityWorkspace
	})
	claude := testProfileCR("claude", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.Harness = multicavaxv1alpha1.HarnessClaudeCode
		p.Spec.ModelProvider = "anthropic"
		p.Spec.MCPCredentials = nil
		p.Spec.MCPServers = nil
	})
	r, c := newTestReconciler(t, br, testProfileCR("main"), claude)
	api := &fakeRuntimeAPI{visibility: map[string]string{}}
	r.NewRuntimeAPI = func(_, token string) RuntimeAPI { api.token = token; return api }
	readyWorker(t, r, c, br)

	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter, "an unregistered worker is checked again")
	require.Empty(t, currentBridge(t, c, br).Status.Runtimes)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)

	api.runtimes = []RegisteredRuntime{
		{ID: "rt-other", DaemonID: "someone-else", Provider: "opencode", Visibility: "private"},
		registeredAs(br, "rt-stale", "main", "claude", "private"),
		registeredAs(br, "rt-main", "main", "opencode", "private"),
	}
	reconcileOK(t, r, br)
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{{Profile: "main", RuntimeID: "rt-main", Provider: "opencode"}},
		currentBridge(t, c, br).Status.Runtimes, "a runtime is matched by daemon ID and provider")
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "(1 of 2 known)")

	api.runtimes = append(api.runtimes, registeredAs(br, "rt-claude", "claude", "claude", "public"))
	res, err = r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, secretResync, res.RequeueAfter, "a ready bridge is resynced")
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{
		{Profile: "claude", RuntimeID: "rt-claude", Provider: "claude"},
		{Profile: "main", RuntimeID: "rt-main", Provider: "opencode"},
	}, currentBridge(t, c, br).Status.Runtimes)
	require.Equal(t, "pat-123", api.token, "visibility is changed as the runtimes' owner")
	require.Equal(t, map[string]string{"rt-main": "public"}, api.visibility)

	clear(api.visibility)
	reconcileOK(t, r, br)
	require.Empty(t, api.visibility, "an unchanged visibility is not written again")
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
}

func TestRuntimeIDsConfigMap(t *testing.T) {
	ctx := context.Background()
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.RuntimeIDsConfigMap = &multicavaxv1alpha1.RuntimeIDsConfigMap{Name: "runtime-ids"}
	})
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	api := &fakeRuntimeAPI{visibility: map[string]string{}}
	r.NewRuntimeAPI = func(string, string) RuntimeAPI { return api }
	readyWorker(t, r, c, br)
	reconcileOK(t, r, br)
	key := client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}
	var cm corev1.ConfigMap
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, &cm)), "no ConfigMap before a runtime registers")

	api.runtimes = []RegisteredRuntime{registeredAs(br, "rt-1", "main", "opencode", "public")}
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, map[string]string{"main": "rt-1"}, cm.Data)
	requireOwner(t, br, cm.OwnerReferences)
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)

	updateObject(t, c, &cm, func() { cm.Data["main"] = "edited" })
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, "rt-1", cm.Data["main"], "edits are reverted")

	foreign := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "someone-elses", Namespace: testNamespace},
		Data:       map[string]string{"main": "theirs"},
	}
	require.NoError(t, c.Create(ctx, foreign))
	updateObject(t, c, br, func() { br.Spec.RuntimeIDsConfigMap = &multicavaxv1alpha1.RuntimeIDsConfigMap{Name: foreign.Name} })
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonConfigMapConflict).Message, `ConfigMap "someone-elses" exists`)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(foreign), foreign))
	require.Equal(t, "theirs", foreign.Data["main"], "a ConfigMap the bridge does not own is not overwritten")
	require.Empty(t, foreign.OwnerReferences)
}

// labeledOnly hides the Deployments and ServiceAccounts the operator does not
// label, like the manager's cache.
type labeledOnly struct{ client.Client }

func (c labeledOnly) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *appsv1.Deployment, *corev1.ServiceAccount:
	default:
		return c.Client.Get(ctx, key, obj, opts...)
	}
	found := obj.DeepCopyObject().(client.Object)
	if err := c.Client.Get(ctx, key, found, opts...); err != nil {
		return err
	}
	if found.GetLabels()["app.kubernetes.io/managed-by"] != "multica-ax-operator" {
		return apierrors.NewNotFound(schema.GroupResource{}, key.Name)
	}
	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(found).Elem())
	return nil
}

// Worker objects that exist but are not the runtime's are reported, not
// adopted, whether the manager sees them (uncached kinds) or not.
func TestWorkerConflict(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	foreign := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: workerName(br.Name), Namespace: testNamespace}}
	require.NoError(t, c.Create(ctx, foreign))
	for _, cl := range []client.Client{c, labeledOnly{c}} {
		r.Client = cl
		reconcileOK(t, r, br)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
			"Deployment "+testNamespace+"/"+foreign.Name+" exists")
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(foreign), foreign))
		require.Empty(t, foreign.OwnerReferences)
	}

	require.NoError(t, c.Delete(ctx, foreign))
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: credentialRoleName(br), Namespace: "creds"}}
	require.NoError(t, c.Create(ctx, role))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"Role creds/"+role.Name+" exists")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(role), role))
	require.Empty(t, role.Rules)
}

// Objects labelled before the bridge label's rename are the bridge's: they are
// adopted and relabelled, not reported as conflicts.
func TestWorkerAdoptsLegacyLabel(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	legacy := managedLabels(br.Name)
	delete(legacy, bridgeLabel)
	legacy[legacyBridgeLabel] = br.Name
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: workerName(br.Name), Namespace: testNamespace, Labels: maps.Clone(legacy)}}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: credentialRoleName(br), Namespace: "creds", Labels: maps.Clone(legacy)}}
	require.NoError(t, c.Create(ctx, dep))
	require.NoError(t, c.Create(ctx, role))

	reconcileOK(t, r, br)
	cond := meta.FindStatusCondition(currentBridge(t, c, br).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotEqual(t, multicavaxv1alpha1.ReasonWorkerConflict, cond.Reason, cond.Message)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), dep))
	require.Equal(t, managedLabels(br.Name), dep.Labels)
	requireOwner(t, br, dep.OwnerReferences)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(role), role))
	require.Equal(t, managedLabels(br.Name), role.Labels)
	require.NotEmpty(t, role.Rules)
}

// The runtime's own objects stay its own after label and owner edits: labels
// and the controller reference are restored, and labels others add are kept.
func TestWorkerLabelDrift(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: workerName(br.Name), Namespace: testNamespace}}
	updateObject(t, c, dep, func() {
		delete(dep.Labels, bridgeLabel)
		dep.Labels["team"] = "ops"
	})
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: configSecretName(br.Name), Namespace: testNamespace}}
	updateObject(t, c, secret, func() { secret.OwnerReferences = nil })
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), dep))
	require.Equal(t, br.Name, dep.Labels[bridgeLabel])
	require.Equal(t, "ops", dep.Labels["team"])
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(secret), secret))
	requireOwner(t, br, secret.OwnerReferences)
	cond := meta.FindStatusCondition(currentBridge(t, c, br).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotEqual(t, multicavaxv1alpha1.ReasonWorkerConflict, cond.Reason, cond.Message)
}

func TestAgentIDFromCredentials(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	creds := testCredentialsCR("ignored", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Spec.AgentID = ""
		cr.Spec.AgentIDFrom = &multicavaxv1alpha1.AgentIDSource{ConfigMapKeyRef: multicavaxv1alpha1.ConfigMapKeySelector{Name: "reviewer"}}
	})
	r, c := newTestReconciler(t, br, testProfileCR("main"), creds)
	cr := &MulticaAXAgentCredentialsReconciler{Client: c}
	reconcileCredentials := func(reason string) *metav1.Condition {
		t.Helper()
		res, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(creds)})
		require.NoError(t, err)
		if reason != multicavaxv1alpha1.ReasonReady {
			require.Equal(t, registrationPoll, res.RequeueAfter)
			return requireCredentialsReady(t, c, creds, metav1.ConditionFalse, reason)
		}
		return requireCredentialsReady(t, c, creds, metav1.ConditionTrue, reason)
	}

	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Empty(t, bindingIDs(workerConfig(t, c, br)), "the worker renders without the waiting credentials")
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"agent credentials waiting for their agent: cred-ignored")
	require.Contains(t, reconcileCredentials(multicavaxv1alpha1.ReasonAgentUnavailable).Message, `ConfigMap "reviewer" not found`)
	require.Empty(t, currentCredentials(t, c, creds).Status.Bridges, "unresolved credentials apply nowhere")

	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "reviewer", Namespace: testNamespace}, Data: map[string]string{"other": "x"}}
	require.NoError(t, c.Create(ctx, cm))
	require.Contains(t, reconcileCredentials(multicavaxv1alpha1.ReasonAgentUnavailable).Message, `has no key "agentID"`)
	updateObject(t, c, cm, func() { cm.Data["agentID"] = " " })
	reconcileCredentials(multicavaxv1alpha1.ReasonAgentUnresolved)

	updateObject(t, c, cm, func() { cm.Data["agentID"] = "agent-42\n" })
	reconcileOK(t, r, br)
	require.Equal(t, []string{"agent-42"}, bindingIDs(workerConfig(t, c, br)), "the value is trimmed")
	reconcileCredentials(multicavaxv1alpha1.ReasonReady)
	got := currentCredentials(t, c, creds)
	require.Equal(t, "agent-42", got.Status.AgentID, "status.agentID serves the AgentID printer column")
	require.Equal(t, []string{br.Name}, got.Status.Bridges)
}

func currentCredentials(t *testing.T, c client.Client, cr *multicavaxv1alpha1.MulticaAXAgentCredentials) *multicavaxv1alpha1.MulticaAXAgentCredentials {
	t.Helper()
	var out multicavaxv1alpha1.MulticaAXAgentCredentials
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(cr), &out))
	return &out
}

func requireCredentialsReady(t *testing.T, c client.Client, cr *multicavaxv1alpha1.MulticaAXAgentCredentials, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	cond := meta.FindStatusCondition(currentCredentials(t, c, cr).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotNil(t, cond)
	require.Equal(t, status, cond.Status, cond.Message)
	require.Equal(t, reason, cond.Reason, cond.Message)
	return cond
}

func TestCredentialsStatus(t *testing.T) {
	ctx := context.Background()
	older := testCredentialsCR("agent-1", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Name, cr.CreationTimestamp = "older", metav1.NewTime(time.Unix(100, 0))
	})
	newer := testCredentialsCR("agent-1", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Name, cr.CreationTimestamp = "newer", metav1.NewTime(time.Unix(200, 0))
	})
	byRef := testCredentialsCR("by-ref", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Spec.AgentID = ""
		cr.Spec.AgentRef = &multicavaxv1alpha1.LocalObjectReference{Name: "ghost"}
	})
	second := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Name = "second" })
	elsewhere := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Name, br.Namespace = "elsewhere", "other" })
	_, c := newTestReconciler(t, testBridge(), second, elsewhere, testProfileCR("main"), older, newer, byRef)
	cr := &MulticaAXAgentCredentialsReconciler{Client: c}
	for _, obj := range []*multicavaxv1alpha1.MulticaAXAgentCredentials{older, newer, byRef} {
		_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(obj)})
		require.NoError(t, err)
	}

	requireCredentialsReady(t, c, older, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
	require.Equal(t, []string{"second", "workspace-1"}, currentCredentials(t, c, older).Status.Bridges, "every bridge in the namespace applies them")
	require.Contains(t, requireCredentialsReady(t, c, newer, metav1.ConditionFalse, multicavaxv1alpha1.ReasonAgentConflict).Message, `older agent credentials "older"`)
	require.Empty(t, currentCredentials(t, c, newer).Status.Bridges)
	require.Contains(t, requireCredentialsReady(t, c, byRef, metav1.ConditionFalse, multicavaxv1alpha1.ReasonAgentUnavailable).Message, `MulticaAgent "ghost" not found`)

	agent := testMulticaObject(multicaAgentGVK, "ghost", nil)
	agent.Object["status"] = map[string]any{"agentID": "agent-7"}
	require.NoError(t, c.Create(ctx, agent))
	_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(byRef)})
	require.NoError(t, err)
	requireCredentialsReady(t, c, byRef, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
	require.Equal(t, "agent-7", currentCredentials(t, c, byRef).Status.AgentID)
}

func TestProfileStatus(t *testing.T) {
	ctx := context.Background()
	other := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Name = "other" }, withProfiles("main", "extra"))
	bad := testProfileCR("bad", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.TaskImage = "ghcr.io/x/actor:latest" })
	_, c := newTestReconciler(t, testBridge(), other, testProfileCR("main"), testProfileCR("extra"), bad)
	pr := &MulticaAXProfileReconciler{Client: c}
	status := func(name string) multicavaxv1alpha1.MulticaAXProfileStatus {
		t.Helper()
		key := client.ObjectKey{Namespace: testNamespace, Name: name}
		_, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		var p multicavaxv1alpha1.MulticaAXProfile
		require.NoError(t, c.Get(ctx, key, &p))
		return p.Status
	}

	main := status("main")
	require.Equal(t, []string{"other", "workspace-1"}, main.Bridges)
	require.Equal(t, metav1.ConditionTrue, meta.FindStatusCondition(main.Conditions, multicavaxv1alpha1.ConditionReady).Status)
	require.Equal(t, []string{"other"}, status("extra").Bridges)

	badStatus := status("bad")
	require.Empty(t, badStatus.Bridges)
	cond := meta.FindStatusCondition(badStatus.Conditions, multicavaxv1alpha1.ConditionReady)
	require.Equal(t, multicavaxv1alpha1.ReasonInvalidSpec, cond.Reason)
	require.Contains(t, cond.Message, "must be pinned by a sha256 digest")
}

func TestClassStatus(t *testing.T) {
	ctx := context.Background()
	_, c := newTestReconciler(t)
	cr := &MulticaAXBridgeClassReconciler{Client: c}
	accepted := func() *metav1.Condition {
		t.Helper()
		_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: testClassName}})
		require.NoError(t, err)
		var class multicavaxv1alpha1.MulticaAXBridgeClass
		require.NoError(t, c.Get(ctx, client.ObjectKey{Name: testClassName}, &class))
		return meta.FindStatusCondition(class.Status.Conditions, multicavaxv1alpha1.ConditionAccepted)
	}
	cond := accepted()
	require.Equal(t, metav1.ConditionTrue, cond.Status, cond.Message)
	require.Equal(t, multicavaxv1alpha1.ReasonAccepted, cond.Reason)

	class := testClass()
	updateObject(t, c, class, func() { class.Spec.Tasks.Image = "ghcr.io/x/actor:latest" })
	cond = accepted()
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, multicavaxv1alpha1.ReasonInvalidSpec, cond.Reason)
	require.Contains(t, cond.Message, "must be pinned by a sha256 digest")

	updateObject(t, c, class, func() { class.Spec.Tasks.Image = "" })
	require.Contains(t, accepted().Message, "no AX task image", "without a manager default the class needs its own")
	cr.DefaultTaskImage = "task@sha256:" + strings.Repeat("d", 64)
	cr.BridgeImage = "bridge"
	require.Equal(t, metav1.ConditionTrue, accepted().Status)
}

// failingRuntimeAPI fails every call.
type failingRuntimeAPI struct{}

func (failingRuntimeAPI) OwnRuntimes(context.Context, string) ([]RegisteredRuntime, error) {
	return nil, errors.New("multica GET /api/runtimes?owner=me: HTTP 502")
}

func (failingRuntimeAPI) SetVisibility(context.Context, string, string, string) error { return nil }

func TestRuntimeAPITransportError(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	_, err := NewRuntimeAPI(srv.URL, "pat").OwnRuntimes(context.Background(), "ws")
	require.ErrorContains(t, err, "connection refused", "the transport error is kept")
	require.NotContains(t, err.Error(), "pat")
}

// A ready Deployment whose runtime sync fails is not Ready.
func TestRemoteErrorIsNotReady(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	r.NewRuntimeAPI = func(string, string) RuntimeAPI { return failingRuntimeAPI{} }
	readyWorker(t, r, c, br)
	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonRemoteError).Message, "HTTP 502")
}

func TestWorkerIdentity(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)

	name := workerName(br.Name)
	dep := workerDeployment(t, c, br)
	require.Equal(t, name, dep.Spec.Template.Spec.ServiceAccountName)
	var sa corev1.ServiceAccount
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: name}, &sa))
	var binding rbacv1.RoleBinding
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: name}, &binding))
	require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: name, Namespace: testNamespace}}, binding.Subjects)

	env := workerEnv(t, c, br)
	require.Equal(t, routerTLSMountPath+"/ca.crt", env["ATENET_ROUTER_CA_FILE"].Value)
	require.Equal(t, routerTLSMountPath+"/credential-bundle.pem", env["ATENET_ROUTER_CLIENT_CERT_FILE"].Value)
	require.True(t, slices.ContainsFunc(dep.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "atenet-router-tls" }))

	class := testClass()
	updateObject(t, c, class, func() { class.Spec.Atenet.PodIdentity = new(false) })
	reconcileOK(t, r, br)
	require.NotContains(t, workerEnv(t, c, br), "ATENET_ROUTER_CLIENT_CERT_FILE")
}

// Same-named runtimes in different namespaces get distinct, unowned Role and
// RoleBinding in a shared credential namespace.
func TestWorkerIdentitySharedCredentialNamespace(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	other := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Namespace = "other" })
	var otherSecrets []client.Object
	for _, s := range testSecrets() {
		s.SetNamespace("other")
		otherSecrets = append(otherSecrets, s)
	}
	r, c := newTestReconciler(t, append(otherSecrets, br, other, testProfileCR("main"),
		testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Namespace = "other" }))...)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	reconcileOK(t, r, br)
	reconcileOK(t, r, other)

	for _, owner := range []*multicavaxv1alpha1.MulticaAXBridge{br, other} {
		name := "multica-ax-" + owner.Namespace + ".workspace-1"
		var role rbacv1.Role
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "creds", Name: name}, &role))
		require.Empty(t, role.OwnerReferences)
		var binding rbacv1.RoleBinding
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "creds", Name: name}, &binding))
		require.Equal(t, name, binding.RoleRef.Name)
		require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: workerName(owner.Name), Namespace: owner.Namespace}}, binding.Subjects)
	}
}

func TestVisibilityDefaultsToWorkspace(t *testing.T) {
	for visibility, want := range map[multicavaxv1alpha1.Visibility]string{
		"": "public", multicavaxv1alpha1.VisibilityWorkspace: "public", multicavaxv1alpha1.VisibilityPrivate: "private",
	} {
		br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.Standalone.Visibility = visibility })
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		api := &fakeRuntimeAPI{visibility: map[string]string{}, runtimes: []RegisteredRuntime{registeredAs(br, "rt-1", "main", "opencode", "unset")}}
		r.NewRuntimeAPI = func(string, string) RuntimeAPI { return api }
		readyWorker(t, r, c, br)
		reconcileOK(t, r, br)
		require.Equal(t, want, api.visibility["rt-1"], "visibility %q", visibility)
	}
}

// The runtime IDs ConfigMap carries exactly the template's annotations and
// labels, plus the operator's labels.
func TestRuntimeIDsConfigMapMetadata(t *testing.T) {
	ctx := context.Background()
	mirror := map[string]string{"mirror.example.com/namespaces": "multica"}
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.RuntimeIDsConfigMap = &multicavaxv1alpha1.RuntimeIDsConfigMap{
			Name:     "runtime-ids",
			Template: &multicavaxv1alpha1.ObjectMetaTemplate{Annotations: mirror, Labels: map[string]string{"team": "ops"}},
		}
	})
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	r.NewRuntimeAPI = func(string, string) RuntimeAPI {
		return &fakeRuntimeAPI{visibility: map[string]string{}, runtimes: []RegisteredRuntime{registeredAs(br, "rt-1", "main", "opencode", "public")}}
	}
	readyWorker(t, r, c, br)
	reconcileOK(t, r, br)

	key := client.ObjectKey{Namespace: testNamespace, Name: "runtime-ids"}
	var cm corev1.ConfigMap
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, mirror, cm.Annotations)
	require.Equal(t, "ops", cm.Labels["team"])
	require.Equal(t, "multica-ax-operator", cm.Labels["app.kubernetes.io/managed-by"], "the operator's labels stay, so its cache sees the ConfigMap")

	updateObject(t, c, br, func() { br.Spec.RuntimeIDsConfigMap.Template = nil })
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Empty(t, cm.Annotations)
	require.Equal(t, managedLabels(br.Name), cm.Labels)
}

func TestStatusWatchMapping(t *testing.T) {
	two := testBridge(withProfiles("main", "extra"))
	_, c := newTestReconciler(t, testCredentialsCR("agent-1"), testCredentialsCR("agent-2"),
		testCredentialsCR("agent-3", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) { cr.Namespace = "other" }))
	mapped := func(h handler.EventHandler, obj client.Object) []string {
		t.Helper()
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer q.ShutDown()
		h.Create(context.Background(), event.CreateEvent{Object: obj}, q)
		var names []string
		for q.Len() > 0 {
			req, _ := q.Get()
			require.Equal(t, obj.GetNamespace(), req.Namespace)
			names = append(names, req.Name)
			q.Done(req)
		}
		return names
	}

	require.ElementsMatch(t, []string{"main", "extra"}, mapped(handler.EnqueueRequestsFromMapFunc(profilesOfBridge), two))
	require.ElementsMatch(t, []string{"cred-agent-1", "cred-agent-2"}, mapped(mapNamespace(c, allCredentials), two))
	require.ElementsMatch(t, []string{"cred-agent-1", "cred-agent-2"}, mapped(mapNamespace(c, allCredentials), testCredentialsCR("agent-1")))
}
