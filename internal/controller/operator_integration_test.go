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
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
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
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/kube"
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
		DaemonID:   identity.NativeDaemonID(br.Spec.Standalone.WorkspaceID, config.DefaultBridgeName, profile),
		Provider:   provider,
		Visibility: visibility,
	}
}

func TestRuntimeIDsAndVisibility(t *testing.T) {
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Visibility = multicavaxv1alpha1.VisibilityWorkspace
	})
	r, c := newTestReconciler(t, br, testProfileCR("main"), claudeProfile("claude"), anthropicEndpointCR("anthropic"))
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
	mainEntry := multicavaxv1alpha1.BridgeRuntime{Profile: "main", Harness: multicavaxv1alpha1.HarnessOpenCode, RuntimeID: "rt-main", Provider: "opencode"}
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{mainEntry},
		currentBridge(t, c, br).Status.Runtimes, "a runtime is matched by daemon ID and provider")
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "(1 of 2 known)")

	api.runtimes = append(api.runtimes, registeredAs(br, "rt-claude", "claude", "claude", "public"))
	res, err = r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, secretResync, res.RequeueAfter, "a ready bridge is resynced")
	require.Equal(t, []multicavaxv1alpha1.BridgeRuntime{
		{Profile: "claude", Harness: multicavaxv1alpha1.HarnessClaudeCode, RuntimeID: "rt-claude", Provider: "claude"},
		mainEntry,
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
	require.Equal(t, map[string]string{"main.opencode": "rt-1"}, cm.Data)
	requireOwner(t, br, cm.OwnerReferences)
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)

	updateObject(t, c, &cm, func() { cm.Data["main.opencode"] = "edited" })
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, "rt-1", cm.Data["main.opencode"], "edits are reverted")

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
	withWorkerNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: credentialRoleName(br, "creds"), Namespace: "creds"}}
	require.NoError(t, c.Create(ctx, role))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"Role creds/"+role.Name+" exists")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(role), role))
	require.Empty(t, role.Rules)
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
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: configSecretName(workerName(br.Name)), Namespace: testNamespace}}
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
	cr := &MulticaAXAgentCredentialsReconciler{Client: c, APIReader: c}
	reconcileCredentials := func(reason string) *metav1.Condition {
		t.Helper()
		res, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(creds)})
		require.NoError(t, err)
		if reason != multicavaxv1alpha1.ReasonReady {
			require.Equal(t, registrationPoll, res.RequeueAfter)
			return requireCredentialsReady(t, c, creds, metav1.ConditionFalse, reason)
		}
		require.Equal(t, secretResync, res.RequeueAfter, "a resolved agentIDFrom is still polled")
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
	cr := &MulticaAXAgentCredentialsReconciler{Client: c, APIReader: c}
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
	br := testBridge()
	bad := testProfileCR("bad", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.TaskImage = "ghcr.io/x/actor:latest" })
	_, c := newTestReconciler(t, br, testProfileCR("main"), bad,
		testProfileCR("lost", forBridge("ghost")),
		testProfileCR("typo", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.ModelEndpoints[0].Name = "gw2" }))
	updateObject(t, c, br, func() {})
	br.Status.Runtimes = []multicavaxv1alpha1.BridgeRuntime{
		{Profile: "main", Harness: multicavaxv1alpha1.HarnessOpenCode, RuntimeID: "rt-1", Provider: "opencode"},
		{Profile: "bad", Harness: multicavaxv1alpha1.HarnessOpenCode, RuntimeID: "rt-2", Provider: "opencode"},
	}
	require.NoError(t, c.Status().Update(ctx, br))
	pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
	accepted := func(name string) (multicavaxv1alpha1.MulticaAXProfileStatus, *metav1.Condition) {
		t.Helper()
		key := client.ObjectKey{Namespace: testNamespace, Name: name}
		_, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		var p multicavaxv1alpha1.MulticaAXProfile
		require.NoError(t, c.Get(ctx, key, &p))
		return p.Status, meta.FindStatusCondition(p.Status.Conditions, multicavaxv1alpha1.ConditionAccepted)
	}

	main, cond := accepted("main")
	require.Equal(t, metav1.ConditionTrue, cond.Status, cond.Message)
	require.Equal(t, "workspace-1", main.Bridge)
	require.Equal(t, []multicavaxv1alpha1.ProfileRuntime{{Harness: multicavaxv1alpha1.HarnessOpenCode, RuntimeID: "rt-1", Provider: "opencode"}}, main.Runtimes)

	badStatus, cond := accepted("bad")
	require.Equal(t, multicavaxv1alpha1.ReasonInvalidSpec, cond.Reason)
	require.Contains(t, cond.Message, "must be pinned by a sha256 digest")
	require.Len(t, badStatus.Runtimes, 1, "a profile that is not Accepted keeps its runtimes")

	_, cond = accepted("lost")
	require.Equal(t, multicavaxv1alpha1.ReasonBridgeUnavailable, cond.Reason)
	_, cond = accepted("typo")
	require.Equal(t, multicavaxv1alpha1.ReasonEndpointUnavailable, cond.Reason)
	require.Contains(t, cond.Message, `MulticaAXModelEndpoint "gw2", which does not exist`)
}

// Profiles and agent credentials see the admission the bridge reconciler
// applies: a bridge it would not run serves and applies nothing.
func TestStatusFollowsBridgeAdmission(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testCredentialsCR("agent-1"))
	pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
	cr := &MulticaAXAgentCredentialsReconciler{Client: c, APIReader: c}
	check := func(reason string, applied []string) {
		t.Helper()
		reconcileOK(t, r, br)
		requireReady(t, c, br, metav1.ConditionFalse, reason)
		_, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: testNamespace, Name: "main"}})
		require.NoError(t, err)
		var p multicavaxv1alpha1.MulticaAXProfile
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "main"}, &p))
		require.Equal(t, reason, meta.FindStatusCondition(p.Status.Conditions, multicavaxv1alpha1.ConditionAccepted).Reason)
		creds := testCredentialsCR("agent-1")
		_, err = cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(creds)})
		require.NoError(t, err)
		require.Equal(t, applied, currentCredentials(t, c, creds).Status.Bridges)
	}

	class := testClass()
	updateObject(t, c, class, func() { class.Spec.WorkerNamespace = workerNS })
	check(multicavaxv1alpha1.ReasonWorkerNamespaceMissing, nil)

	createNamespace(t, c, workerNS)
	r.WatchNamespace, pr.WatchNamespace, cr.WatchNamespace = testNamespace, testNamespace, testNamespace
	check(multicavaxv1alpha1.ReasonInvalidSpec, nil)

	require.NoError(t, c.Delete(ctx, class))
	check(multicavaxv1alpha1.ReasonClassUnavailable, nil)
}

func TestModelEndpointStatus(t *testing.T) {
	ctx := context.Background()
	both := testEndpointCR("both", func(e *multicavaxv1alpha1.MulticaAXModelEndpoint) { e.Spec.Include = []string{"claude-*"} })
	internal := testEndpointCR("internal", func(e *multicavaxv1alpha1.MulticaAXModelEndpoint) { e.Spec.BaseURL = "https://models.svc" })
	_, c := newTestReconciler(t, testProfileCR("main"), testProfileCR("second"), both, internal)
	er := &MulticaAXModelEndpointReconciler{Client: c}
	accepted := func(name string) (multicavaxv1alpha1.MulticaAXModelEndpointStatus, *metav1.Condition) {
		t.Helper()
		key := client.ObjectKey{Namespace: testNamespace, Name: name}
		_, err := er.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		var e multicavaxv1alpha1.MulticaAXModelEndpoint
		require.NoError(t, c.Get(ctx, key, &e))
		return e.Status, meta.FindStatusCondition(e.Status.Conditions, multicavaxv1alpha1.ConditionAccepted)
	}
	gw, cond := accepted("gw")
	require.Equal(t, metav1.ConditionTrue, cond.Status, cond.Message)
	require.Equal(t, []string{"main", "second"}, gw.Profiles)
	_, cond = accepted("both")
	require.Equal(t, multicavaxv1alpha1.ReasonInvalidSpec, cond.Reason)
	require.Contains(t, cond.Message, "both models and include")
	_, cond = accepted("internal")
	require.Contains(t, cond.Message, `host "models.svc" is not allowed`)
}

// Secrets in a shared credential namespace must exist and opt in to the
// bridge's namespace and host.
func TestSecretOptIn(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	both := func(namespaces, hosts string) map[string]string {
		return map[string]string{kube.AllowedNamespacesAnnotation: namespaces, kube.AllowedHostsAnnotation: hosts}
	}
	shared := func(name string, annotations map[string]string) *corev1.Secret {
		s := testSecret(name, map[string]string{"token": "x"})
		s.Namespace, s.Annotations = "creds", annotations
		return s
	}
	endpointKey := shared("multica-endpoint-gw", nil)
	agentKey := shared("multica-agent-cred-agent-1-git.internal.example", both("team-a, "+testNamespace, "git.internal.example"))
	mcpKey := shared("mcp-cred", both("*", "mcp.internal.example"))
	main := testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.GitCredentials = nil })
	r, c := newTestReconciler(t, br, main, testProfileCR("second", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.GitCredentials = []multicavaxv1alpha1.HostCredential{{Host: "github.com", SecretRef: &multicavaxv1alpha1.SecretKeySelector{Name: "team-git"}}}
	}), testCredentialsCR("agent-1"), endpointKey, agentKey, mcpKey, shared("team-git", both("*", "github.com")),
		shared("multica-main-git-github.com", both(testNamespace, "github.com")))
	withWorkerNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonNoProfiles)

	pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
	profileReason := func(name string) *metav1.Condition {
		t.Helper()
		res, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: testNamespace, Name: name}})
		require.NoError(t, err)
		require.Equal(t, secretResync, res.RequeueAfter, "unwatched Secrets are resynced")
		var p multicavaxv1alpha1.MulticaAXProfile
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: name}, &p))
		return meta.FindStatusCondition(p.Status.Conditions, multicavaxv1alpha1.ConditionAccepted)
	}
	cond := profileReason("main")
	require.Equal(t, multicavaxv1alpha1.ReasonSecretNotAllowed, cond.Reason)
	require.Contains(t, cond.Message, `MulticaAXModelEndpoint gw spec.auth: Secret "multica-endpoint-gw" in the shared credential namespace "creds" does not allow namespace "multica-system"`)

	updateObject(t, c, endpointKey, func() { endpointKey.Annotations = both(testNamespace, "elsewhere.example.com") })
	require.Contains(t, profileReason("main").Message, `does not allow host "gw.example.com"; add it (or "*") to the Secret's multica-ax.dev/allowed-hosts annotation`)

	updateObject(t, c, endpointKey, func() { endpointKey.Annotations = both(testNamespace, "GW.example.com") })
	reconcileOK(t, r, br)
	cfg := workerConfig(t, c, br)
	require.Equal(t, []string{"main", "second"}, slices.Sorted(maps.Keys(cfg.Profiles)))
	require.Equal(t, []string{"agent-1"}, bindingIDs(cfg))
	require.Equal(t, testNamespace, workerEnv(t, c, br)["BRIDGE_NAMESPACE"].Value)

	updateObject(t, c, agentKey, func() { agentKey.Annotations = both("*", "other.example.com") })
	reconcileOK(t, r, br)
	require.Empty(t, bindingIDs(workerConfig(t, c, br)))
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"agent credentials left out because a Secret they reference does not allow this namespace: cred-agent-1")
	cr := &MulticaAXAgentCredentialsReconciler{Client: c, APIReader: c}
	_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: testNamespace, Name: "cred-agent-1"}})
	require.NoError(t, err)
	require.Contains(t, requireCredentialsReady(t, c, testCredentialsCR("agent-1"), metav1.ConditionFalse, multicavaxv1alpha1.ReasonSecretNotAllowed).Message,
		`Secret "multica-agent-cred-agent-1-git.internal.example" in the shared credential namespace "creds" does not allow host "git.internal.example"`)

	// A default git Secret may be missing, but one that exists must opt in.
	gitKey := shared("multica-main-git-api.github.com", nil)
	require.NoError(t, c.Create(ctx, gitKey))
	require.Contains(t, profileReason("main").Message, `spec.gitCredentials[api.github.com]: Secret "multica-main-git-api.github.com" in the shared credential namespace "creds" does not allow namespace`)
	require.NoError(t, c.Delete(ctx, gitKey))
	// An explicit git secretRef must exist.
	require.NoError(t, c.Delete(ctx, currentSecret(t, c, "creds", "team-git")))
	require.Contains(t, profileReason("second").Message, `Secret "team-git" does not exist`)

	require.NoError(t, c.Delete(ctx, mcpKey))
	cond = profileReason("main")
	require.Equal(t, multicavaxv1alpha1.ReasonSecretUnavailable, cond.Reason)
	require.Contains(t, cond.Message, `spec.mcpCredentials[mcp.internal.example]: Secret "mcp-cred" does not exist in the shared credential namespace "creds"; create it with the annotations multica-ax.dev/allowed-namespaces: multica-system and multica-ax.dev/allowed-hosts: mcp.internal.example`)
}

// A Secret missing from the shared credential namespace leaves the worker as
// it is; one that denies the namespace leaves the profile out.
func TestMissingSharedSecretLeavesWorker(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	main := testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.GitCredentials = nil })
	r, c := newTestReconciler(t, br, main)
	withWorkerNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	reconcileOK(t, r, br)
	hash := workerHash(t, c, br)

	mcpKey := currentSecret(t, c, "creds", "mcp-cred")
	require.NoError(t, c.Delete(ctx, mcpKey))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonSecretUnavailable).Message,
		`MulticaAXProfile main: spec.mcpCredentials[mcp.internal.example]: Secret "mcp-cred" does not exist`)
	require.Equal(t, hash, workerHash(t, c, br), "the only profile's missing Secret does not drain the worker")

	mcpKey.ResourceVersion = ""
	require.NoError(t, c.Create(ctx, mcpKey))
	late := testProfileCR("late", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.GitCredentials = nil
		p.Spec.MCPCredentials[0].SecretRef.Name = "late-cred"
	})
	require.NoError(t, c.Create(ctx, late))
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonSecretUnavailable)
	require.Equal(t, []string{"main"}, slices.Sorted(maps.Keys(workerConfig(t, c, br).Profiles)), "a profile with a missing Secret is not served")

	denied := testSecret("late-cred", map[string]string{"key": "x"})
	denied.Namespace = "creds"
	denied.Annotations = map[string]string{kube.AllowedNamespacesAnnotation: "team-b", kube.AllowedHostsAnnotation: "*"}
	require.NoError(t, c.Create(ctx, denied))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "late (SecretNotAllowed)")
	require.Equal(t, []string{"main"}, slices.Sorted(maps.Keys(workerConfig(t, c, br).Profiles)))
}

// An extra gateway rule's Secret is checked for every hostname of the rule.
func TestExtraRuleCredentialsGated(t *testing.T) {
	ctx := context.Background()
	withRule := func(uri string) *multicavaxv1alpha1.MulticaAXProfile {
		return testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) {
			p.Spec.GitCredentials, p.Spec.MCPCredentials, p.Spec.MCPServers = nil, nil, nil
			p.Spec.ExtraGatewayRules = []apiextensionsv1.JSON{{Raw: []byte(`{"https":{"hostnames":["db.internal.example","db2.internal.example"],` +
				`"effects":{"replaceHeaders":[{"header":"Authorization","credentialUri":"` + uri + `"}]}}}`)}}
		})
	}
	endpointKey := testSecret("multica-endpoint-gw", map[string]string{"api-key": "x"})
	endpointKey.Namespace = "creds"
	endpointKey.Annotations = map[string]string{kube.AllowedNamespacesAnnotation: "*", kube.AllowedHostsAnnotation: "*"}
	_, c := newTestReconciler(t, endpointKey)
	accept := func(p *multicavaxv1alpha1.MulticaAXProfile, credNS string) error {
		t.Helper()
		_, _, err := acceptProfile(ctx, c, c, p, credNS)
		return err
	}
	reason := func(err error) string {
		t.Helper()
		cerr, ok := errors.AsType[*conditionError](err)
		require.True(t, ok, "%v", err)
		return cerr.Reason
	}

	shared := withRule("ate-secret://k8s.io/default/creds/db-cred/token")
	err := accept(shared, "creds")
	require.Equal(t, multicavaxv1alpha1.ReasonSecretUnavailable, reason(err))
	require.Contains(t, err.Error(), `spec.extraGatewayRules[0].https.effects.replaceHeaders[0].credentialUri: Secret "db-cred" does not exist`)

	dbKey := testSecret("db-cred", map[string]string{"token": "x"})
	dbKey.Namespace = "creds"
	dbKey.Annotations = map[string]string{kube.AllowedNamespacesAnnotation: testNamespace, kube.AllowedHostsAnnotation: "db.internal.example"}
	require.NoError(t, c.Create(ctx, dbKey))
	err = accept(shared, "creds")
	require.Equal(t, multicavaxv1alpha1.ReasonSecretNotAllowed, reason(err))
	require.Contains(t, err.Error(), `does not allow host "db2.internal.example"`, "every hostname of the rule must be allowed")

	updateObject(t, c, dbKey, func() { dbKey.Annotations[kube.AllowedHostsAnnotation] = "db.internal.example,db2.internal.example" })
	require.NoError(t, accept(shared, "creds"))

	for _, credNS := range []string{"creds", testNamespace} {
		for _, uri := range []string{"ate-secret://k8s.io/default/elsewhere/db-cred/token", "https://db-cred"} {
			require.Equal(t, multicavaxv1alpha1.ReasonInvalidSpec, reason(accept(withRule(uri), credNS)), "%s in %s", uri, credNS)
		}
	}
	require.NoError(t, accept(withRule("ate-secret://k8s.io/default/"+testNamespace+"/db-cred/token"), testNamespace),
		"the bridge's own namespace is not gated")
}

// Secret names derive from the normalized host, whatever the CR's case.
func TestSecretOptInNormalizesHosts(t *testing.T) {
	cfg, err := validateProfile(testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.GitCredentials = []multicavaxv1alpha1.HostCredential{{Host: "GitHub.com "}}
		p.Spec.MCPCredentials[0].Host = "MCP.internal.example"
		p.Spec.MCPServers = map[string]multicavaxv1alpha1.MCPServerSpec{"refs": {URL: "https://MCP.internal.example"}}
	}), testEndpoints(), "creds")
	require.NoError(t, err)
	var names, hosts []string
	for _, s := range profileSecrets(cfg, "main") {
		names, hosts = append(names, s.Name), append(hosts, s.Host)
	}
	require.Equal(t, []string{"multica-endpoint-gw", "multica-main-git-github.com", "mcp-cred"}, names)
	require.Equal(t, []string{"gw.example.com", "github.com", "mcp.internal.example"}, hosts)

	creds := credentialsSecrets(testCredentialsCR("agent-1", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Spec.Credentials[0].Host = "Git.Internal.Example"
	}), "agent-1", "creds")
	require.Equal(t, "multica-agent-cred-agent-1-git.internal.example", creds[0].Name)
	require.Equal(t, "git.internal.example", creds[0].Host)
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
	require.Equal(t, "/var/run/atenet-router/ca.crt", env["ATENET_ROUTER_CA_FILE"].Value)
	require.Equal(t, "/var/run/atenet-router/credential-bundle.pem", env["ATENET_ROUTER_CLIENT_CERT_FILE"].Value)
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
		testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Namespace = "other" }),
		testEndpointCR("gw", func(e *multicavaxv1alpha1.MulticaAXModelEndpoint) { e.Namespace = "other" }))...)
	withWorkerNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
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
		require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: workerAt(t, c, owner).Name, Namespace: workerNS}}, binding.Subjects)
	}
}

func TestVisibilityDefaultsToWorkspace(t *testing.T) {
	for visibility, want := range map[multicavaxv1alpha1.Visibility]string{
		"": "public", multicavaxv1alpha1.VisibilityWorkspace: "public", multicavaxv1alpha1.VisibilityPrivate: "private",
	} {
		br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.Visibility = visibility })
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
	two := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Name = "two" })
	extra := testProfileCR("extra", forBridge("two"), func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.ModelEndpoints = append(p.Spec.ModelEndpoints, multicavaxv1alpha1.LocalObjectReference{Name: "solo"})
	})
	_, c := newTestReconciler(t, testProfileCR("main", forBridge("two")), extra, testProfileCR("third"),
		testCredentialsCR("agent-1"), testCredentialsCR("agent-2"),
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

	pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
	require.ElementsMatch(t, []string{"main", "extra"}, mapped(pr.profilesBy(profileBridgeIndex), two))
	require.ElementsMatch(t, []string{"main", "extra", "third"}, mapped(pr.profilesBy(profileEndpointIndex), testEndpointCR("gw")))
	require.ElementsMatch(t, []string{"gw", "solo"}, mapped(handler.EnqueueRequestsFromMapFunc(endpointsOfProfile), extra))
	require.ElementsMatch(t, []string{"cred-agent-1", "cred-agent-2"}, mapped(mapNamespace(c), two))
	require.ElementsMatch(t, []string{"cred-agent-1", "cred-agent-2"}, mapped(mapNamespace(c), testCredentialsCR("agent-1")))
}

// A class change enqueues the profiles and agent credentials of its bridges.
func TestStatusWatchMappingClass(t *testing.T) {
	ctx := context.Background()
	other := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Name, br.Spec.BridgeClassName = "other", "other-class"
	})
	_, c := newTestReconciler(t, testBridge(), other, testProfileCR("main"), testProfileCR("solo", forBridge("other")),
		testCredentialsCR("agent-1"), testCredentialsCR("agent-2", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) { cr.Namespace = "elsewhere" }))
	names := func(requests []reconcile.Request) []string {
		var out []string
		for _, req := range requests {
			out = append(out, req.Namespace+"/"+req.Name)
		}
		return out
	}
	pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
	require.ElementsMatch(t, []string{testNamespace + "/main"}, names(pr.profilesOfClass(ctx, testClass())))
	require.ElementsMatch(t, []string{testNamespace + "/main", testNamespace + "/solo"}, names(pr.profilesInNamespace(ctx, testNamespaceObject(nil))))
	cr := &MulticaAXAgentCredentialsReconciler{Client: c, APIReader: c}
	require.ElementsMatch(t, []string{testNamespace + "/cred-agent-1"}, names(cr.credentialsOfClass(ctx, testClass())))
}

func currentSecret(t *testing.T, c client.Client, namespace, name string) *corev1.Secret {
	t.Helper()
	var s corev1.Secret
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, &s))
	return &s
}

// A profile is Accepted only by a bridge that may run a worker.
func TestProfileStatusNeedsServingBridge(t *testing.T) {
	ctx := context.Background()
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.BridgeClassName = "missing" })
	_, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
	pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
	accepted := func() *metav1.Condition {
		t.Helper()
		_, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: testNamespace, Name: "main"}})
		require.NoError(t, err)
		var p multicavaxv1alpha1.MulticaAXProfile
		require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "main"}, &p))
		return meta.FindStatusCondition(p.Status.Conditions, multicavaxv1alpha1.ConditionAccepted)
	}
	require.Equal(t, multicavaxv1alpha1.ReasonClassUnavailable, accepted().Reason)

	updateObject(t, c, br, func() { br.Spec.BridgeClassName = testClassName })
	require.Equal(t, multicavaxv1alpha1.ReasonAccepted, accepted().Reason)

	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
			From:     multicavaxv1alpha1.NamespacesFromSelector,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "platform"}},
		}
	})
	require.Equal(t, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed, accepted().Reason)
}
