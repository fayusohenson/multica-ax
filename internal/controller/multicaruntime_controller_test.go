package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

const testNamespace = "multica-system"

const testClassName = "standard"

func testClass(mutate ...func(*multicavaxv1alpha1.MulticaRuntimeClass)) *multicavaxv1alpha1.MulticaRuntimeClass {
	class := &multicavaxv1alpha1.MulticaRuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: testClassName, Generation: 1},
		Spec: multicavaxv1alpha1.MulticaRuntimeClassSpec{
			AX:     multicavaxv1alpha1.AXSpec{ServerEndpoint: "ax-server.ax-system:8080"},
			Atenet: multicavaxv1alpha1.AtenetSpec{RouterEndpoint: "https://router.atenet.example:443"},
			Tasks:  multicavaxv1alpha1.TasksSpec{Image: "ghcr.io/fayusohenson/multica-ax-actor-opencode@sha256:" + strings.Repeat("a", 64)},
			Bridge: multicavaxv1alpha1.BridgeSpec{Image: "ghcr.io/fayusohenson/multica-ax@sha256:" + strings.Repeat("b", 64)},
		},
	}
	for _, m := range mutate {
		m(class)
	}
	return class
}

// testRuntime adopts every binding in the namespace and defaults to the
// "main" profile.
func testRuntime(mutate ...func(*multicavaxv1alpha1.MulticaRuntime)) *multicavaxv1alpha1.MulticaRuntime {
	rt := &multicavaxv1alpha1.MulticaRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "workspace-1",
			Namespace:  testNamespace,
			UID:        "runtime-uid",
			Generation: 1,
		},
		Spec: multicavaxv1alpha1.MulticaRuntimeSpec{
			RuntimeClassName:             testClassName,
			ServerURL:                    "https://multica.example.com",
			WorkspaceID:                  "ws-demo-1",
			TokenSecretRef:               multicavaxv1alpha1.SecretKeySelector{Name: "workspace-token"},
			AgentServerPasswordSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "workspace-server-password"},
			AgentBindingSelector:         &metav1.LabelSelector{},
			DefaultProfileRef:            &multicavaxv1alpha1.LocalObjectReference{Name: "main"},
		},
		// What resolveSecrets records, for tests that render directly.
		Status: multicavaxv1alpha1.MulticaRuntimeStatus{WorkspaceID: "ws-demo-1"},
	}
	for _, m := range mutate {
		m(rt)
	}
	return rt
}

func testSecret(name string, data map[string]string) *corev1.Secret {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Data:       map[string][]byte{},
	}
	for k, v := range data {
		s.Data[k] = []byte(v)
	}
	return s
}

// testSecrets are the Secrets testRuntime references, with default keys.
func testSecrets() []client.Object {
	return []client.Object{
		testSecret("workspace-token", map[string]string{"token": "pat-123"}),
		testSecret("workspace-server-password", map[string]string{"password": "server-pw"}),
	}
}

func testProfileCR(name string, mutate ...func(*multicavaxv1alpha1.MulticaProfile)) *multicavaxv1alpha1.MulticaProfile {
	p := &multicavaxv1alpha1.MulticaProfile{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Spec: multicavaxv1alpha1.MulticaProfileSpec{
			Model:          "anthropic/claude-sonnet-4",
			ModelProvider:  "gw.internal",
			GitCredentials: []multicavaxv1alpha1.HostCredential{{Host: "github.com"}, {Host: "api.github.com"}},
			NetworkProfile: multicavaxv1alpha1.NetworkProfileDeveloper,
			AllowedHosts:   []string{"registry.npmjs.org"},
			BlockedHosts:   []string{"evil.example.com"},
			MCPServers:     map[string]multicavaxv1alpha1.MCPServerSpec{"refs": {URL: "https://mcp.internal.example"}},
			MCPCredentials: []multicavaxv1alpha1.HostCredential{{
				Host:      "mcp.internal.example",
				Header:    "X-Api-Key",
				SecretRef: &multicavaxv1alpha1.SecretKeySelector{Name: "mcp-cred", Key: "key"},
			}},
			AgentConfig: &apiextensionsv1.JSON{Raw: []byte(`{"theme":"dark"}`)},
			ExtraGatewayRules: []apiextensionsv1.JSON{
				{Raw: []byte(`{"https":{"hostnames":["db.internal.example"],"ports":{"numbers":[5432]}}}`)},
			},
		},
	}
	for _, m := range mutate {
		m(p)
	}
	return p
}

func testAdoption() *adoptResult {
	return testAdoptionWithBinding("main")
}

func testAdoptionWithBinding(profileRef string) *adoptResult {
	return &adoptResult{
		Profiles: map[string]config.Profile{"main": configProfileFromCR(testProfileCR("main"))},
		Bindings: map[string]config.Binding{"agent-1": {
			Profile:     profileRef,
			Credentials: []config.HostCredential{{Host: "git.internal.example", Header: "X-Git-Token", Prefix: "Token "}},
		}},
		DefaultProfile: "main",
	}
}

// testAdoptionWithProfile is testAdoption with the "main" profile CR mutated.
func testAdoptionWithProfile(mutate ...func(*multicavaxv1alpha1.MulticaProfile)) *adoptResult {
	adopted := testAdoption()
	adopted.Profiles["main"] = configProfileFromCR(testProfileCR("main", mutate...))
	return adopted
}

func testAdoptionWithModel(model string) *adoptResult {
	adopted := testAdoption()
	p := adopted.Profiles["main"]
	p.Model = model
	adopted.Profiles["main"] = p
	return adopted
}

func testBindingCR(agentID, profileRef string, mutate ...func(*multicavaxv1alpha1.MulticaAgentBinding)) *multicavaxv1alpha1.MulticaAgentBinding {
	b := &multicavaxv1alpha1.MulticaAgentBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "bind-" + agentID, Namespace: testNamespace},
		Spec: multicavaxv1alpha1.MulticaAgentBindingSpec{
			AgentID:    agentID,
			ProfileRef: multicavaxv1alpha1.LocalObjectReference{Name: profileRef},
			Credentials: []multicavaxv1alpha1.HostCredential{{
				Host:   "git.internal.example",
				Header: "X-Git-Token",
				Prefix: "Token ",
			}},
		},
	}
	for _, m := range mutate {
		m(b)
	}
	return b
}

// newTestReconciler builds a fake-client reconciler over objs plus the
// Secrets testRuntime references.
func newTestReconciler(t *testing.T, objs ...client.Object) (*MulticaRuntimeReconciler, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, multicavaxv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(statusKinds()...).
		WithObjects(append(append(testSecrets(), testClass()), objs...)...).
		Build()
	r := &MulticaRuntimeReconciler{
		Client:           c,
		Scheme:           scheme,
		BridgeImage:      "manager-bridge:default",
		DefaultTaskImage: "manager-task@sha256:" + strings.Repeat("c", 64),
	}
	return r, c
}

func statusKinds() []client.Object {
	return []client.Object{
		&multicavaxv1alpha1.MulticaRuntime{}, &multicavaxv1alpha1.MulticaRuntimeClass{},
		&multicavaxv1alpha1.MulticaProfile{}, &multicavaxv1alpha1.MulticaAgentBinding{}, &appsv1.Deployment{},
	}
}

func reconcileOK(t *testing.T, r *MulticaRuntimeReconciler, rt *multicavaxv1alpha1.MulticaRuntime) {
	t.Helper()
	_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
	require.NoError(t, err)
}

// updateObject re-reads obj, applies mutate and writes it back.
func updateObject[T client.Object](t *testing.T, c client.Client, obj T, mutate func()) {
	t.Helper()
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(obj), obj))
	mutate()
	require.NoError(t, c.Update(context.Background(), obj))
}

func envMap(t *testing.T, env []corev1.EnvVar) map[string]string {
	t.Helper()
	out := make(map[string]string, len(env))
	for _, e := range env {
		require.NotContains(t, out, e.Name)
		out[e.Name] = e.Value
	}
	return out
}

func hash8(input string) string {
	sum := sha256.Sum256([]byte(input))
	return hex.EncodeToString(sum[:])[:8]
}

func TestReconcileCreatesWorker(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"), testBindingCR("agent-1", "main"))
	reconcileOK(t, r, rt)

	dep := workerDeployment(t, c, rt)
	require.Equal(t, "multica-ax-workspace-1", dep.Name)
	require.Equal(t, int32(1), *dep.Spec.Replicas)
	require.Equal(t, appsv1.RecreateDeploymentStrategyType, dep.Spec.Strategy.Type)
	require.Equal(t, dep.Spec.Selector.MatchLabels, dep.Spec.Template.Labels)
	require.NotEmpty(t, dep.Spec.Template.Annotations[configHashAnnotation])
	requireOwner(t, rt, dep.OwnerReferences)

	container := dep.Spec.Template.Spec.Containers[0]
	require.Equal(t, testClass().Spec.Bridge.Image, container.Image)
	require.Equal(t, []string{"--config", "/etc/multica-ax/config.json"}, container.Args)

	env := workerEnv(t, c, rt)
	require.Equal(t, "ws-demo-1", env["MULTICA_WORKSPACE_ID"].Value)
	require.Equal(t, testNamespace, env["CREDENTIAL_NAMESPACE"].Value)
	for name, want := range map[string]string{
		tokenEnvName:          "workspace-token/token",
		serverPasswordEnvName: "workspace-server-password/password",
	} {
		e := env[name]
		require.Empty(t, e.Value, "%s must not be rendered as a literal", name)
		require.Equal(t, want, e.ValueFrom.SecretKeyRef.Name+"/"+e.ValueFrom.SecretKeyRef.Key)
	}

	var secret corev1.Secret
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: configSecretName(rt.Name)}, &secret))
	requireOwner(t, rt, secret.OwnerReferences)
	require.NotEmpty(t, secret.Data[configFileName])
	require.NotContains(t, string(secret.Data[configFileName]), "pat-123")
	require.NotContains(t, string(secret.Data[configFileName]), "server-pw")

	got := currentRuntime(t, c, rt)
	require.Equal(t, rt.Generation, got.Status.ObservedGeneration)
	require.Equal(t, dep.Name, got.Status.WorkerDeployment.Name)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "0/1 replicas ready")

	dep.Status.ReadyReplicas = 1
	require.NoError(t, c.Status().Update(ctx, dep))
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"waiting for the worker to register", "a ready Deployment is not Ready until the runtime registers")
}

func TestWorkspaceIDFromTokenSecret(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Spec.WorkspaceID = ""
		rt.Status = multicavaxv1alpha1.MulticaRuntimeStatus{}
	})
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonSecretUnavailable).Message,
		`Secret "workspace-token" has no key "workspaceID"`)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: workerName(rt.Name)}, &appsv1.Deployment{})
	require.True(t, apierrors.IsNotFound(err), "no worker without a workspace ID")

	token := testSecret("workspace-token", nil)
	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-from-secret") })
	reconcileOK(t, r, rt)
	require.Equal(t, "ws-from-secret", workerEnv(t, c, rt)["MULTICA_WORKSPACE_ID"].Value)
	require.Equal(t, "ws-from-secret", currentRuntime(t, c, rt).Status.WorkspaceID)

	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-other") })
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message,
		`workspace ID changed from "ws-from-secret" to "ws-other"`)
	require.Equal(t, "ws-from-secret", workerEnv(t, c, rt)["MULTICA_WORKSPACE_ID"].Value, "the worker is not re-keyed")
}

// A reconcile that fails after reading the token Secret must not pin its
// workspace ID: only an ensured worker records it.
func TestFailedRenderDoesNotRecordWorkspaceID(t *testing.T) {
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Spec.WorkspaceID = ""
		rt.Status = multicavaxv1alpha1.MulticaRuntimeStatus{}
	})
	token := testSecret("workspace-token", nil)
	r, c := newTestReconciler(t, rt)
	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-wrong") })
	reconcileOK(t, r, rt)
	requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonProfileUnavailable)
	require.Empty(t, currentRuntime(t, c, rt).Status.WorkspaceID)

	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-right") })
	require.NoError(t, c.Create(context.Background(), testProfileCR("main")))
	reconcileOK(t, r, rt)
	require.Equal(t, "ws-right", currentRuntime(t, c, rt).Status.WorkspaceID)
}

func TestMissingClass(t *testing.T) {
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.RuntimeClassName = "ghost" })
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonClassUnavailable).Message,
		`MulticaRuntimeClass "ghost" not found`)
}

func TestProfileAdoption(t *testing.T) {
	adopted := func(t *testing.T, rt *multicavaxv1alpha1.MulticaRuntime, objs ...client.Object) renderedConfig {
		t.Helper()
		r, c := newTestReconciler(t, append([]client.Object{rt}, objs...)...)
		reconcileOK(t, r, rt)
		return workerConfig(t, c, rt)
	}
	profiles := func(cfg renderedConfig) []string { return slices.Sorted(maps.Keys(cfg.Profiles)) }
	all := []client.Object{
		testProfileCR("main"), testProfileCR("bound"), testProfileCR("unused"),
		testBindingCR("agent-1", "bound"),
	}

	// The default profile plus the profiles of adopted bindings; nothing else.
	cfg := adopted(t, testRuntime(), all...)
	require.Equal(t, []string{"bound", "main"}, profiles(cfg))
	require.Equal(t, "main", cfg.DefaultProfile)

	// A nil selector adopts no binding, so only the default profile.
	cfg = adopted(t, testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.AgentBindingSelector = nil }), all...)
	require.Equal(t, []string{"main"}, profiles(cfg))
	require.Empty(t, cfg.Bindings)

	// One profile among the bindings needs no defaultProfileRef.
	cfg = adopted(t, testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.DefaultProfileRef = nil }), all...)
	require.Equal(t, []string{"bound"}, profiles(cfg))
	require.Equal(t, "bound", cfg.DefaultProfile)
}

func TestDefaultProfileRequired(t *testing.T) {
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.DefaultProfileRef = nil })
	r, c := newTestReconciler(t, rt, testProfileCR("a"), testProfileCR("b"),
		testBindingCR("agent-1", "a"), testBindingCR("agent-2", "b"))
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message,
		"spec.defaultProfileRef is required: the adopted bindings use more than one profile (a, b)")

	updateObject(t, c, rt, func() { rt.Spec.AgentBindingSelector = nil })
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message, "no profile adopted")

	updateObject(t, c, rt, func() { rt.Spec.DefaultProfileRef = &multicavaxv1alpha1.LocalObjectReference{Name: "b"} })
	reconcileOK(t, r, rt)
	require.Equal(t, "b", workerConfig(t, c, rt).DefaultProfile)
}

// TestInputErrorsLeaveWorkerUntouched: every user-fixable input error sets
// Ready=False with its reason and never modifies an existing worker.
func TestInputErrorsLeaveWorkerUntouched(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(rt *multicavaxv1alpha1.MulticaRuntime)
		reason string
		msg    string
	}{
		{
			name: "missing default profile",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) {
				rt.Spec.DefaultProfileRef = &multicavaxv1alpha1.LocalObjectReference{Name: "ghost"}
			},
			reason: multicavaxv1alpha1.ReasonProfileUnavailable,
			msg:    `spec.defaultProfileRef names MulticaProfile "ghost", which does not exist`,
		},
		{
			name: "missing password ref (object created before the field was required)",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) {
				rt.Spec.AgentServerPasswordSecretRef = multicavaxv1alpha1.SecretKeySelector{}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.agentServerPasswordSecretRef.name is required",
		},
		{
			name:   "missing Secret",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.AgentServerPasswordSecretRef.Name = "absent" },
			reason: multicavaxv1alpha1.ReasonSecretUnavailable,
			msg:    `Secret "absent" not found`,
		},
		{
			name:   "missing key",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.AgentServerPasswordSecretRef.Key = "absent" },
			reason: multicavaxv1alpha1.ReasonSecretUnavailable,
			msg:    `has no key "absent"`,
		},
		{
			name: "password resolves to the Multica token",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) {
				rt.Spec.AgentServerPasswordSecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "workspace-token", Key: "token"}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "same value as spec.tokenSecretRef",
		},
		{
			name: "invalid selector",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) {
				rt.Spec.AgentBindingSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "a", Operator: "Bogus"}}}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.agentBindingSelector is invalid",
		},
		{
			name:   "plaintext server URL",
			mutate: func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.ServerURL = "http://multica.example.com" },
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.serverURL",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rt := testRuntime()
			r, c := newTestReconciler(t, rt, testProfileCR("main"))

			fresh := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Name = "fresh" })
			tc.mutate(fresh)
			require.NoError(t, c.Create(context.Background(), fresh))
			reconcileOK(t, r, fresh)
			ready := requireReady(t, c, fresh, metav1.ConditionFalse, tc.reason)
			require.Contains(t, ready.Message, tc.msg)
			var deps appsv1.DeploymentList
			require.NoError(t, c.List(context.Background(), &deps, client.InNamespace(testNamespace)))
			require.Empty(t, deps.Items, "no worker may be created from invalid input")

			reconcileOK(t, r, rt)
			version := workerDeployment(t, c, rt).ResourceVersion
			updateObject(t, c, rt, func() { tc.mutate(rt) })
			reconcileOK(t, r, rt)
			requireReady(t, c, rt, metav1.ConditionFalse, tc.reason)
			require.Equal(t, version, workerDeployment(t, c, rt).ResourceVersion, "invalid input must not churn the worker")
		})
	}
}

// TestClassErrorsLeaveWorkerUntouched: an invalid class change is reported on
// its runtimes without touching their workers.
func TestClassErrorsLeaveWorkerUntouched(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*multicavaxv1alpha1.MulticaRuntimeClass)
		reason string
		msg    string
	}{
		{
			name: "postgres journal without its Secret",
			mutate: func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
				c.Spec.Journal = &multicavaxv1alpha1.JournalSpec{
					Type:     multicavaxv1alpha1.JournalPostgres,
					Postgres: &multicavaxv1alpha1.PostgresJournal{URLSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "journal-dsn"}},
				}
			},
			reason: multicavaxv1alpha1.ReasonSecretUnavailable,
			msg:    `spec.journal.postgres.urlSecretRef: Secret "journal-dsn" not found in namespace "multica-system"`,
		},
		{
			name:   "unpinned task image",
			mutate: func(c *multicavaxv1alpha1.MulticaRuntimeClass) { c.Spec.Tasks.Image = "ghcr.io/x/actor:latest" },
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "must be pinned by a sha256 digest",
		},
		{
			name: "zero run deadline",
			mutate: func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
				c.Spec.Tasks.RunDeadline = &metav1.Duration{}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.tasks.runDeadline must be positive",
		},
		{
			name: "unsupported resource",
			mutate: func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
				c.Spec.Tasks.Resources = &multicavaxv1alpha1.TaskResources{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "only cpu and memory",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rt := testRuntime()
			r, c := newTestReconciler(t, rt, testProfileCR("main"))
			reconcileOK(t, r, rt)
			version := workerDeployment(t, c, rt).ResourceVersion

			class := testClass()
			updateObject(t, c, class, func() { tc.mutate(class) })
			reconcileOK(t, r, rt)
			require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, tc.reason).Message, tc.msg)
			require.Equal(t, version, workerDeployment(t, c, rt).ResourceVersion, "an invalid class must not churn the worker")
		})
	}
}

func TestInputChangesRollWorker(t *testing.T) {
	ctx := context.Background()
	profile := testProfileCR("main")
	binding := testBindingCR("agent-1", "main")
	class := testClass()
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, profile, binding)
	reconcileOK(t, r, rt)

	version := workerDeployment(t, c, rt).ResourceVersion
	statusVersion := currentRuntime(t, c, rt).ResourceVersion
	reconcileOK(t, r, rt)
	require.Equal(t, version, workerDeployment(t, c, rt).ResourceVersion, "an unchanged render must not write the Deployment")
	require.Equal(t, statusVersion, currentRuntime(t, c, rt).ResourceVersion, "an unchanged status must not be written")

	// The API server defaults pod template fields the render leaves unset;
	// those defaults must not read as drift.
	dep := workerDeployment(t, c, rt)
	dep.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyAlways
	dep.Spec.Template.Spec.Containers[0].TerminationMessagePath = "/dev/termination-log"
	dep.Spec.Template.Spec.Containers[0].ImagePullPolicy = corev1.PullIfNotPresent
	require.NoError(t, c.Update(ctx, dep))
	version = workerDeployment(t, c, rt).ResourceVersion
	reconcileOK(t, r, rt)
	require.Equal(t, version, workerDeployment(t, c, rt).ResourceVersion, "server-defaulted fields must not churn the Deployment")

	changes := map[string]func(){
		"spec": func() { updateObject(t, c, rt, func() { rt.Spec.MaxConcurrency = 7 }) },
		"class": func() {
			updateObject(t, c, class, func() { class.Spec.Tasks.RunDeadline = &metav1.Duration{Duration: 2 * time.Hour} })
		},
		"profile": func() {
			updateObject(t, c, profile, func() { profile.Spec.Model = "other/model" })
		},
		"binding": func() {
			updateObject(t, c, binding, func() { binding.Spec.Credentials[0].Host = "second.internal.example" })
		},
		"password": func() {
			require.NoError(t, c.Update(ctx, testSecret("workspace-server-password", map[string]string{"password": "rotated"})))
		},
	}
	for _, input := range []string{"spec", "class", "profile", "binding", "password"} {
		before := workerHash(t, c, rt)
		changes[input]()
		reconcileOK(t, r, rt)
		require.NotEqual(t, before, workerHash(t, c, rt), "a %s change must roll the worker", input)
	}
}

func TestAgentBindingAdoption(t *testing.T) {
	ctx := context.Background()
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"), testBindingCR("agent-1", "main"))

	reconcileOK(t, r, rt)
	require.Equal(t, []string{"agent-1"}, bindingIDs(workerConfig(t, c, rt)), "{} adopts every binding")

	labeled := testBindingCR("agent-2", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Labels = map[string]string{"adopt": "yes"}
	})
	require.NoError(t, c.Create(ctx, labeled))
	updateObject(t, c, rt, func() {
		rt.Spec.AgentBindingSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"adopt": "yes"}}
	})
	reconcileOK(t, r, rt)
	require.Equal(t, []string{"agent-2"}, bindingIDs(workerConfig(t, c, rt)))

	// A binding's profile is adopted with it.
	require.NoError(t, c.Create(ctx, testProfileCR("other", func(p *multicavaxv1alpha1.MulticaProfile) { p.Spec.Model = "other/model" })))
	updateObject(t, c, labeled, func() { labeled.Spec.ProfileRef.Name = "other" })
	reconcileOK(t, r, rt)
	require.Contains(t, workerConfig(t, c, rt).Profiles, "other")

	updateObject(t, c, labeled, func() { labeled.Spec.ProfileRef.Name = "ghost" })
	reconcileOK(t, r, rt)
	ready := requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonProfileUnavailable)
	require.Contains(t, ready.Message, `agent binding "bind-agent-2" names MulticaProfile "ghost", which does not exist`)
}

func TestAgentConflict(t *testing.T) {
	older := testBindingCR("agent-1", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Name = "older"
		b.CreationTimestamp = metav1.NewTime(time.Unix(100, 0))
	})
	newer := testBindingCR("agent-1", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Name = "newer"
		b.CreationTimestamp = metav1.NewTime(time.Unix(200, 0))
		b.Spec.Credentials = nil
	})
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"), older, newer)
	reconcileOK(t, r, rt)
	require.Equal(t, []string{"agent-1"}, bindingIDs(workerConfig(t, c, rt)))
	require.Contains(t, string(workerConfig(t, c, rt).Bindings["agent-1"]), "git.internal.example", "the older binding wins")
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"left out because an older binding binds the same agent: newer")
}

func TestWatchMapping(t *testing.T) {
	ctx := context.Background()
	selectorRuntime := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Name = "runtime-selector"
		rt.Spec.DefaultProfileRef = &multicavaxv1alpha1.LocalObjectReference{Name: "selected-default"}
		rt.Spec.AgentBindingSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"adopt": "yes"}}
	})
	allRuntime := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Name = "runtime-all" })
	noneRuntime := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Name = "runtime-none"
		rt.Spec.AgentBindingSelector = nil
	})
	labeled := func(obj client.Object, key, value string) client.Object {
		obj.SetLabels(map[string]string{key: value})
		return obj
	}
	r, _ := newTestReconciler(t, selectorRuntime, allRuntime, noneRuntime,
		testBindingCR("bound", "via-binding"))

	requested := func(obj client.Object, matcher matcherFor) []string {
		var names []string
		namespace, match := matcher(ctx, obj)
		for _, req := range r.requestsFor(ctx, namespace, match) {
			names = append(names, req.Name)
		}
		return names
	}

	require.ElementsMatch(t, []string{"runtime-all", "runtime-none"}, requested(testProfileCR("main"), r.profileMatcher))
	require.ElementsMatch(t, []string{"runtime-selector"}, requested(testProfileCR("selected-default"), r.profileMatcher))
	require.ElementsMatch(t, []string{"runtime-all"}, requested(testProfileCR("via-binding"), r.profileMatcher),
		"a profile named by an adopted binding maps to the runtime")
	require.Empty(t, requested(testProfileCR("unmatched"), r.profileMatcher))

	bindingMatcher := func(_ context.Context, obj client.Object) (string, runtimeMatcher) {
		return obj.GetNamespace(), func(rt *multicavaxv1alpha1.MulticaRuntime) bool {
			return selectorMatches(rt.Spec.AgentBindingSelector, obj)
		}
	}
	require.ElementsMatch(t, []string{"runtime-all"}, requested(testBindingCR("a", "main"), bindingMatcher))
	require.ElementsMatch(t, []string{"runtime-selector", "runtime-all"},
		requested(labeled(testBindingCR("a", "main"), "adopt", "yes"), bindingMatcher))
}

func TestPostgresDSNIsSecretRef(t *testing.T) {
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"), testSecret("journal-dsn", map[string]string{"url": "postgres://u:p@db/x"}))
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.Journal = &multicavaxv1alpha1.JournalSpec{
			Type:     multicavaxv1alpha1.JournalPostgres,
			Postgres: &multicavaxv1alpha1.PostgresJournal{URLSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "journal-dsn"}},
		}
	})
	reconcileOK(t, r, rt)

	env := workerEnv(t, c, rt)
	dsn := env[postgresURLEnvName]
	require.Empty(t, dsn.Value)
	require.Equal(t, "journal-dsn/url", dsn.ValueFrom.SecretKeyRef.Name+"/"+dsn.ValueFrom.SecretKeyRef.Key, `the key defaults to "url"`)
	require.Equal(t, "postgres", env["JOURNAL_BACKEND"].Value)
	require.NotContains(t, env, "JOURNAL_PATH")
	require.False(t, slices.ContainsFunc(workerDeployment(t, c, rt).Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "journal" }))
}

func TestManagerDefaultImages(t *testing.T) {
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.Tasks.Image = ""
		class.Spec.Bridge.Image = ""
	})
	reconcileOK(t, r, rt)
	require.Equal(t, "manager-bridge:default", workerDeployment(t, c, rt).Spec.Template.Spec.Containers[0].Image)
	require.Equal(t, r.DefaultTaskImage, workerEnv(t, c, rt)["AX_TASK_IMAGE"].Value)

	r.BridgeImage = ""
	reconcileOK(t, r, rt)
	require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message, "no worker image")
}

// withProviderPolicy wires r to a fake credential provider in ate-system,
// with its Deployment unless noDeployment.
func withProviderPolicy(r *MulticaRuntimeReconciler, noDeployment bool) *k8sfake.Clientset {
	cs := k8sfake.NewClientset()
	if !noDeployment {
		cs = k8sfake.NewClientset(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "k8s-credential-provider"}})
	}
	r.NamespacePolicy = kube.NewK8sNamespacePolicy(cs, "ate-system")
	r.ProviderRestarter = kube.NewK8sDeploymentRestarter(cs)
	r.CredentialProvider = types.NamespacedName{Namespace: "ate-system", Name: "k8s-credential-provider"}
	return cs
}

func providerRestarts(cs *k8sfake.Clientset) int {
	n := 0
	for _, a := range cs.Actions() {
		if a.Matches("patch", "deployments") {
			n++
		}
	}
	return n
}

func requirePolicyGrants(t *testing.T, r *MulticaRuntimeReconciler, atespace string, namespaces ...string) {
	t.Helper()
	got, err := r.NamespacePolicy.Allowed(context.Background(), atespace)
	require.NoError(t, err)
	require.Equal(t, namespaces, got)
}

func TestNamespacePolicyGrantedAndProviderRestartedOnce(t *testing.T) {
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	cs := withProviderPolicy(r, false)

	reconcileOK(t, r, rt)
	requirePolicyGrants(t, r, deriveAtespace("ws-demo-1"), testNamespace)
	require.Equal(t, 1, providerRestarts(cs))
	requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)

	reconcileOK(t, r, rt)
	require.Equal(t, 1, providerRestarts(cs), "an unchanged policy must not restart the provider")
}

func TestNamespacePolicySharedByRuntimes(t *testing.T) {
	shared := func(name, atespace string) *multicavaxv1alpha1.MulticaRuntime {
		return testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
			rt.Name, rt.UID, rt.Spec.Atespace = name, types.UID(name), atespace
		})
	}
	a, b, other := shared("a", "shared"), shared("b", "shared"), shared("c", "other")
	r, _ := newTestReconciler(t, a, b, other, testProfileCR("main"))
	cs := withProviderPolicy(r, false)

	reconcileOK(t, r, a)
	reconcileOK(t, r, b)
	require.Equal(t, 1, providerRestarts(cs), "a runtime sharing a granted atespace must not restart the provider")
	reconcileOK(t, r, other)
	require.Equal(t, 2, providerRestarts(cs))
	requirePolicyGrants(t, r, "shared", testNamespace)
	requirePolicyGrants(t, r, "other", testNamespace)
}

func TestNamespacePolicyReadOnly(t *testing.T) {
	rt := testRuntime()
	r, c := newTestReconciler(t, rt, testProfileCR("main"))
	cs := withProviderPolicy(r, false)
	r.PolicyReadOnly = true

	reconcileOK(t, r, rt)
	msg := requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable).Message
	require.Contains(t, msg, "allowedNamespaces: ["+testNamespace+"]")
	for _, a := range cs.Actions() {
		require.Equal(t, "get", a.GetVerb(), "a read-only policy must not be written or the provider restarted")
	}

	r.PolicyReadOnly = false
	reconcileOK(t, r, rt)
	r.PolicyReadOnly = true
	cs.ClearActions()
	reconcileOK(t, r, rt)
	requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
	require.Zero(t, providerRestarts(cs))
}

func TestNamespacePolicyFailures(t *testing.T) {
	t.Run("grant denied", func(t *testing.T) {
		rt := testRuntime()
		r, c := newTestReconciler(t, rt, testProfileCR("main"))
		cs := withProviderPolicy(r, false)
		cs.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "k8s-credential-provider-namespace-policy", nil)
		})
		reconcileOK(t, r, rt)
		require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable).Message, "forbidden")
		require.Zero(t, providerRestarts(cs))
	})
	t.Run("restart failed is retried", func(t *testing.T) {
		rt := testRuntime()
		r, c := newTestReconciler(t, rt, testProfileCR("main"))
		cs := withProviderPolicy(r, true)
		reconcileOK(t, r, rt)
		require.Contains(t, requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable).Message, "restarting the credential provider failed")

		_, err := cs.AppsV1().Deployments("ate-system").Create(context.Background(),
			&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "k8s-credential-provider"}}, metav1.CreateOptions{})
		require.NoError(t, err)
		cs.ClearActions()
		reconcileOK(t, r, rt)
		requireReady(t, c, rt, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
		reconcileOK(t, r, rt)
		require.Equal(t, 1, providerRestarts(cs), "the failed restart is retried once")
	})
}

func requireOwner(t *testing.T, rt *multicavaxv1alpha1.MulticaRuntime, refs []metav1.OwnerReference) {
	t.Helper()
	require.Len(t, refs, 1)
	ref := refs[0]
	require.Equal(t, "MulticaRuntime", ref.Kind)
	require.Equal(t, rt.Name, ref.Name)
	require.Equal(t, rt.UID, ref.UID)
	require.True(t, ptr.Deref(ref.Controller, false))
	require.True(t, ptr.Deref(ref.BlockOwnerDeletion, false))
}

func currentRuntime(t *testing.T, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime) *multicavaxv1alpha1.MulticaRuntime {
	t.Helper()
	var out multicavaxv1alpha1.MulticaRuntime
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(rt), &out))
	return &out
}

func requireReady(t *testing.T, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	cond := meta.FindStatusCondition(currentRuntime(t, c, rt).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotNil(t, cond)
	require.Equal(t, status, cond.Status, cond.Message)
	require.Equal(t, reason, cond.Reason, cond.Message)
	return cond
}

func workerDeployment(t *testing.T, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime) *appsv1.Deployment {
	t.Helper()
	var dep appsv1.Deployment
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: rt.Namespace, Name: workerName(rt.Name)}, &dep))
	return &dep
}

func workerHash(t *testing.T, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime) string {
	t.Helper()
	return workerDeployment(t, c, rt).Spec.Template.Annotations[configHashAnnotation]
}

func workerEnv(t *testing.T, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime) map[string]corev1.EnvVar {
	t.Helper()
	env := map[string]corev1.EnvVar{}
	for _, e := range workerDeployment(t, c, rt).Spec.Template.Spec.Containers[0].Env {
		env[e.Name] = e
	}
	return env
}

type renderedConfig struct {
	Profiles       map[string]json.RawMessage `json:"provider_profiles"`
	Bindings       map[string]json.RawMessage `json:"agent_bindings"`
	DefaultProfile string                     `json:"default_profile"`
}

func workerConfig(t *testing.T, c client.Client, rt *multicavaxv1alpha1.MulticaRuntime) renderedConfig {
	t.Helper()
	var secret corev1.Secret
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: rt.Namespace, Name: configSecretName(rt.Name)}, &secret))
	var out renderedConfig
	require.NoError(t, json.Unmarshal(secret.Data[configFileName], &out))
	return out
}

func bindingIDs(cfg renderedConfig) []string {
	var ids []string
	for id := range cfg.Bindings {
		ids = append(ids, id)
	}
	return ids
}
