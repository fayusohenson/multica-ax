package controller

import (
	"context"
	"errors"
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

func readyWorker(t *testing.T, r *MulticaRuntimeReconciler, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime) {
	t.Helper()
	reconcileOK(t, r, rt)
	dep := workerDeployment(t, c, rt)
	dep.Status.ReadyReplicas = 1
	require.NoError(t, c.Status().Update(context.Background(), dep))
}

func TestRuntimeIDAndVisibility(t *testing.T) {
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Spec.Visibility = multicavaxv1alpha1.VisibilityWorkspace
	})
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	api := &fakeRuntimeAPI{visibility: map[string]string{}}
	r.NewRuntimeAPI = func(_, token string) RuntimeAPI { api.token = token; return api }
	readyWorker(t, r, c, rt)

	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter, "an unregistered worker is checked again")
	require.Empty(t, currentRuntime(t, c, rt).Status.RuntimeID)
	requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)

	api.runtimes = []RegisteredRuntime{
		{ID: "rt-other", DaemonID: "someone-else", Visibility: "private"},
		{ID: "rt-1", DaemonID: multicaclient.DaemonID(rt.Spec.WorkspaceID, config.DefaultBridgeName), Visibility: "private"},
	}
	res, err = r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
	require.NoError(t, err)
	require.Equal(t, secretResync, res.RequeueAfter, "a ready runtime is resynced")
	require.Equal(t, "rt-1", currentRuntime(t, c, rt).Status.RuntimeID)
	require.Equal(t, "pat-123", api.token, "visibility is changed as the runtime's owner")
	require.Equal(t, map[string]string{"rt-1": "public"}, api.visibility)

	clear(api.visibility)
	reconcileOK(t, r, rt)
	require.Empty(t, api.visibility, "an unchanged visibility is not written again")
	requireReady(t, c, rt, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
}

func TestRuntimeIDConfigMap(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Spec.RuntimeIDConfigMap = &multicavaxv1alpha1.RuntimeIDConfigMap{Name: "runtime-id"}
	})
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	api := &fakeRuntimeAPI{visibility: map[string]string{}}
	r.NewRuntimeAPI = func(string, string) RuntimeAPI { return api }
	readyWorker(t, r, c, rt)
	reconcileOK(t, r, rt)
	key := client.ObjectKey{Namespace: testNamespace, Name: "runtime-id"}
	var cm corev1.ConfigMap
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, &cm)), "no ConfigMap before the runtime registers")

	api.runtimes = []RegisteredRuntime{{ID: "rt-1", DaemonID: multicaclient.DaemonID(rt.Spec.WorkspaceID, config.DefaultBridgeName), Visibility: "public"}}
	reconcileOK(t, r, rt)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, map[string]string{"runtimeID": "rt-1"}, cm.Data)
	requireOwner(t, rt, cm.OwnerReferences)
	requireReady(t, c, rt, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)

	updateObject(t, c, &cm, func() { cm.Data["runtimeID"] = "edited" })
	reconcileOK(t, r, rt)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, "rt-1", cm.Data["runtimeID"], "edits are reverted")

	foreign := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "someone-elses", Namespace: testNamespace},
		Data:       map[string]string{"runtimeID": "theirs"},
	}
	require.NoError(t, c.Create(ctx, foreign))
	updateObject(t, c, rt, func() { rt.Spec.RuntimeIDConfigMap = &multicavaxv1alpha1.RuntimeIDConfigMap{Name: foreign.Name} })
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonConfigMapConflict).Message, `ConfigMap "someone-elses" exists`)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(foreign), foreign))
	require.Equal(t, "theirs", foreign.Data["runtimeID"], "a ConfigMap the runtime does not own is not overwritten")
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
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	foreign := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: workerName(rt.Name), Namespace: testNamespace}}
	require.NoError(t, c.Create(ctx, foreign))
	for _, cl := range []client.Client{c, labeledOnly{c}} {
		r.Client = cl
		reconcileOK(t, r, rt)
		require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
			"Deployment "+testNamespace+"/"+foreign.Name+" exists")
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(foreign), foreign))
		require.Empty(t, foreign.OwnerReferences)
	}

	require.NoError(t, c.Delete(ctx, foreign))
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: credentialRoleName(rt), Namespace: "creds"}}
	require.NoError(t, c.Create(ctx, role))
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"Role creds/"+role.Name+" exists")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(role), role))
	require.Empty(t, role.Rules)
}

// The runtime's own objects stay its own after label and owner edits: labels
// and the controller reference are restored, and labels others add are kept.
func TestWorkerLabelDrift(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	reconcileOK(t, r, rt)
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: workerName(rt.Name), Namespace: testNamespace}}
	updateObject(t, c, dep, func() {
		delete(dep.Labels, "multica-ax.dev/runtime")
		dep.Labels["team"] = "ops"
	})
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: configSecretName(rt.Name), Namespace: testNamespace}}
	updateObject(t, c, secret, func() { secret.OwnerReferences = nil })
	reconcileOK(t, r, rt)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), dep))
	require.Equal(t, rt.Name, dep.Labels["multica-ax.dev/runtime"])
	require.Equal(t, "ops", dep.Labels["team"])
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(secret), secret))
	requireOwner(t, rt, secret.OwnerReferences)
	cond := meta.FindStatusCondition(currentRuntime(t, c, rt).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotEqual(t, multicavaxv1alpha1.ReasonWorkerConflict, cond.Reason, cond.Message)
}

func TestAgentIDFromBinding(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime()
	binding := testBindingCR("ignored", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Spec.AgentID = ""
		b.Spec.AgentIDFrom = &multicavaxv1alpha1.AgentIDSource{ConfigMapKeyRef: multicavaxv1alpha1.ConfigMapKeySelector{Name: "reviewer"}}
	})
	r, c := newTestReconciler(t, rt, testProfileCR("main"), binding)
	br := &MulticaAgentBindingReconciler{Client: c}
	reconcileBinding := func(reason string) *metav1.Condition {
		t.Helper()
		res, err := br.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(binding)})
		require.NoError(t, err)
		if reason != multicavaxv1alpha1.ReasonReady {
			require.Equal(t, registrationPoll, res.RequeueAfter)
			return requireBindingReady(t, c, binding, metav1.ConditionFalse, reason)
		}
		return requireBindingReady(t, c, binding, metav1.ConditionTrue, reason)
	}

	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Empty(t, bindingIDs(workerConfig(t, c, rt)), "the worker renders without the waiting binding")
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "bindings waiting for their agent: bind-ignored")
	require.Contains(t, reconcileBinding(multicavaxv1alpha1.ReasonAgentUnavailable).Message, `ConfigMap "reviewer" not found`)

	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "reviewer", Namespace: testNamespace}, Data: map[string]string{"other": "x"}}
	require.NoError(t, c.Create(ctx, cm))
	require.Contains(t, reconcileBinding(multicavaxv1alpha1.ReasonAgentUnavailable).Message, `has no key "agentID"`)
	updateObject(t, c, cm, func() { cm.Data["agentID"] = " " })
	reconcileBinding(multicavaxv1alpha1.ReasonAgentUnresolved)

	updateObject(t, c, cm, func() { cm.Data["agentID"] = "agent-42\n" })
	reconcileOK(t, r, rt)
	require.Equal(t, []string{"agent-42"}, bindingIDs(workerConfig(t, c, rt)), "the value is trimmed")
	reconcileBinding(multicavaxv1alpha1.ReasonReady)
	got := currentBinding(t, c, binding)
	require.Equal(t, "agent-42", got.Status.AgentID, "status.agentID serves the AgentID printer column")
	require.Equal(t, []string{rt.Name}, got.Status.Runtimes)
}

func currentBinding(t *testing.T, c client.Client, b *multicavaxv1alpha1.MulticaAgentBinding) *multicavaxv1alpha1.MulticaAgentBinding {
	t.Helper()
	var out multicavaxv1alpha1.MulticaAgentBinding
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(b), &out))
	return &out
}

func requireBindingReady(t *testing.T, c client.Client, b *multicavaxv1alpha1.MulticaAgentBinding, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	cond := meta.FindStatusCondition(currentBinding(t, c, b).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotNil(t, cond)
	require.Equal(t, status, cond.Status, cond.Message)
	require.Equal(t, reason, cond.Reason, cond.Message)
	return cond
}

func TestBindingStatus(t *testing.T) {
	ctx := context.Background()
	older := testBindingCR("agent-1", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Name, b.CreationTimestamp = "older", metav1.NewTime(time.Unix(100, 0))
	})
	newer := testBindingCR("agent-1", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Name, b.CreationTimestamp = "newer", metav1.NewTime(time.Unix(200, 0))
	})
	ghost := testBindingCR("agent-2", "ghost")
	unadopted := testBindingCR("agent-3", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) { b.Labels = map[string]string{"x": "y"} })
	selective := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Name = "selective"
		rt.Spec.AgentBindingSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"x": "y"}}
	})
	_, c := newTestReconciler(t, testRuntime(), selective, testProfileCR("main"), older, newer, ghost, unadopted)
	br := &MulticaAgentBindingReconciler{Client: c}
	for _, b := range []*multicavaxv1alpha1.MulticaAgentBinding{older, newer, ghost, unadopted} {
		_, err := br.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(b)})
		require.NoError(t, err)
	}

	requireBindingReady(t, c, older, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
	require.Contains(t, requireBindingReady(t, c, newer, metav1.ConditionFalse, multicavaxv1alpha1.ReasonAgentConflict).Message, `older binding "older"`)
	require.Contains(t, requireBindingReady(t, c, ghost, metav1.ConditionFalse, multicavaxv1alpha1.ReasonProfileUnavailable).Message, `MulticaProfile "ghost" not found`)
	require.Equal(t, []string{"selective", "workspace-1"}, currentBinding(t, c, unadopted).Status.Runtimes)
	require.Equal(t, []string{"workspace-1"}, currentBinding(t, c, older).Status.Runtimes)
}

func TestProfileStatus(t *testing.T) {
	ctx := context.Background()
	other := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Name = "other"
		rt.Spec.AgentBindingSelector = nil
		rt.Spec.DefaultProfileRef = &multicavaxv1alpha1.LocalObjectReference{Name: "bound"}
	})
	bad := testProfileCR("bad", func(p *multicavaxv1alpha1.MulticaProfile) { p.Spec.TaskImage = "ghcr.io/x/actor:latest" })
	_, c := newTestReconciler(t, testRuntime(), other, testProfileCR("main"), testProfileCR("bound"), bad,
		testBindingCR("agent-1", "bound"))
	pr := &MulticaProfileReconciler{Client: c}
	status := func(name string) multicavaxv1alpha1.MulticaProfileStatus {
		t.Helper()
		key := client.ObjectKey{Namespace: testNamespace, Name: name}
		_, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		var p multicavaxv1alpha1.MulticaProfile
		require.NoError(t, c.Get(ctx, key, &p))
		return p.Status
	}

	bound := status("bound")
	require.Equal(t, []string{"other", "workspace-1"}, bound.Runtimes, "adopted as a default profile and through a binding")
	require.Equal(t, metav1.ConditionTrue, meta.FindStatusCondition(bound.Conditions, multicavaxv1alpha1.ConditionReady).Status)
	require.Equal(t, []string{"workspace-1"}, status("main").Runtimes)

	badStatus := status("bad")
	require.Empty(t, badStatus.Runtimes)
	cond := meta.FindStatusCondition(badStatus.Conditions, multicavaxv1alpha1.ConditionReady)
	require.Equal(t, multicavaxv1alpha1.ReasonInvalidSpec, cond.Reason)
	require.Contains(t, cond.Message, "must be pinned by a sha256 digest")
}

func TestClassStatus(t *testing.T) {
	ctx := context.Background()
	_, c := newTestReconciler(t)
	cr := &MulticaRuntimeClassReconciler{Client: c}
	accepted := func() *metav1.Condition {
		t.Helper()
		_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: testClassName}})
		require.NoError(t, err)
		var class multicavaxv1alpha1.MulticaRuntimeClass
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
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	r.NewRuntimeAPI = func(string, string) RuntimeAPI { return failingRuntimeAPI{} }
	readyWorker(t, r, c, rt)
	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonRemoteError).Message, "HTTP 502")
}

func TestWorkerIdentity(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	reconcileOK(t, r, rt)

	name := workerName(rt.Name)
	dep := workerDeployment(t, c, rt)
	require.Equal(t, name, dep.Spec.Template.Spec.ServiceAccountName)
	var sa corev1.ServiceAccount
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: name}, &sa))
	var binding rbacv1.RoleBinding
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: name}, &binding))
	require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: name, Namespace: testNamespace}}, binding.Subjects)

	env := workerEnv(t, c, rt)
	require.Equal(t, routerTLSMountPath+"/ca.crt", env["ATENET_ROUTER_CA_FILE"].Value)
	require.Equal(t, routerTLSMountPath+"/credential-bundle.pem", env["ATENET_ROUTER_CLIENT_CERT_FILE"].Value)
	require.True(t, slices.ContainsFunc(dep.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "atenet-router-tls" }))

	class := testClass()
	updateObject(t, c, class, func() { class.Spec.Atenet.PodIdentity = new(false) })
	reconcileOK(t, r, rt)
	require.NotContains(t, workerEnv(t, c, rt), "ATENET_ROUTER_CLIENT_CERT_FILE")
}

// Same-named runtimes in different namespaces get distinct, unowned Role and
// RoleBinding in a shared credential namespace.
func TestWorkerIdentitySharedCredentialNamespace(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime()
	other := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Namespace = "other" })
	var otherSecrets []client.Object
	for _, s := range testSecrets() {
		s.SetNamespace("other")
		otherSecrets = append(otherSecrets, s)
	}
	r, c := newTestReconciler(t, append(otherSecrets, rt, other, testProfileCR("main"),
		testProfileCR("main", func(p *multicavaxv1alpha1.MulticaProfile) { p.Namespace = "other" }))...)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	reconcileOK(t, r, rt)
	reconcileOK(t, r, other)

	for _, owner := range []*multicavaxv1alpha1.MulticaRuntime{rt, other} {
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
		rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.Visibility = visibility })
		r, c := newTestReconciler(t, rt, testProfileCR("main"))
		api := &fakeRuntimeAPI{visibility: map[string]string{}, runtimes: []RegisteredRuntime{{
			ID: "rt-1", DaemonID: multicaclient.DaemonID(rt.Spec.WorkspaceID, config.DefaultBridgeName), Visibility: "unset",
		}}}
		r.NewRuntimeAPI = func(string, string) RuntimeAPI { return api }
		readyWorker(t, r, c, rt)
		reconcileOK(t, r, rt)
		require.Equal(t, want, api.visibility["rt-1"], "visibility %q", visibility)
	}
}

// The runtime ID ConfigMap carries exactly the template's annotations and
// labels, plus the operator's labels.
func TestRuntimeIDConfigMapMetadata(t *testing.T) {
	ctx := context.Background()
	mirror := map[string]string{"mirror.example.com/namespaces": "multica"}
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Spec.RuntimeIDConfigMap = &multicavaxv1alpha1.RuntimeIDConfigMap{
			Name:     "runtime-id",
			Template: &multicavaxv1alpha1.ObjectMetaTemplate{Annotations: mirror, Labels: map[string]string{"team": "ops"}},
		}
	})
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	r.NewRuntimeAPI = func(string, string) RuntimeAPI {
		return &fakeRuntimeAPI{visibility: map[string]string{}, runtimes: []RegisteredRuntime{
			{ID: "rt-1", DaemonID: multicaclient.DaemonID(rt.Spec.WorkspaceID, config.DefaultBridgeName), Visibility: "public"},
		}}
	}
	readyWorker(t, r, c, rt)
	reconcileOK(t, r, rt)

	key := client.ObjectKey{Namespace: testNamespace, Name: "runtime-id"}
	var cm corev1.ConfigMap
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Equal(t, mirror, cm.Annotations)
	require.Equal(t, "ops", cm.Labels["team"])
	require.Equal(t, "multica-ax-operator", cm.Labels["app.kubernetes.io/managed-by"], "the operator's labels stay, so its cache sees the ConfigMap")

	updateObject(t, c, rt, func() { rt.Spec.RuntimeIDConfigMap.Template = nil })
	reconcileOK(t, r, rt)
	require.NoError(t, c.Get(ctx, key, &cm))
	require.Empty(t, cm.Annotations)
	require.Equal(t, managedLabels(rt.Name), cm.Labels)
}

func TestStatusWatchMapping(t *testing.T) {
	selective := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Name = "selective"
		rt.Spec.AgentBindingSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"x": "y"}}
	})
	labeled := testBindingCR("agent-1", "bound", func(b *multicavaxv1alpha1.MulticaAgentBinding) { b.Labels = map[string]string{"x": "y"} })
	_, c := newTestReconciler(t, labeled, testBindingCR("agent-2", "main"))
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

	require.ElementsMatch(t, []string{"main", "bound"}, mapped(mapNamespace(c, profilesOfRuntime), testRuntime()))
	require.ElementsMatch(t, []string{"main", "bound"}, mapped(mapNamespace(c, profilesOfRuntime), selective),
		"the default profile and the selected binding's profile")
	require.Equal(t, []string{"bound"}, mapped(handler.EnqueueRequestsFromMapFunc(profileOfBinding), labeled))

	require.ElementsMatch(t, []string{"bind-agent-1", "bind-agent-2"}, mapped(mapNamespace(c, allBindings), labeled))
	require.Equal(t, []string{"bind-agent-1"}, mapped(mapNamespace(c, bindingsOfRuntime), selective))
	require.Equal(t, []string{"bind-agent-2"}, mapped(mapNamespace(c, bindingsOfProfile), testProfileCR("main")))
	require.Empty(t, mapped(mapNamespace(c, bindingsOfProfile), testProfileCR("unused")))
}
