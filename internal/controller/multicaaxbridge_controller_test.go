package controller

import (
	"context"
	"encoding/json"
	"fmt"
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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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
	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

const testNamespace = "multica-system"

const testClassName = "standard"

func testClass(mutate ...func(*multicavaxv1alpha1.MulticaAXBridgeClass)) *multicavaxv1alpha1.MulticaAXBridgeClass {
	class := &multicavaxv1alpha1.MulticaAXBridgeClass{
		ObjectMeta: metav1.ObjectMeta{Name: testClassName, Generation: 1},
		Spec: multicavaxv1alpha1.MulticaAXBridgeClassSpec{
			AX:     multicavaxv1alpha1.AXSpec{ServerEndpoint: "ax-server.ax-system:8080"},
			Atenet: multicavaxv1alpha1.AtenetSpec{RouterEndpoint: "https://router.atenet.example:443"},
			Tasks:  multicavaxv1alpha1.TasksSpec{Image: "ghcr.io/fayusohenson/multica-ax-actor-task@sha256:" + strings.Repeat("a", 64)},
			Bridge: multicavaxv1alpha1.BridgeSpec{Image: "ghcr.io/fayusohenson/multica-ax@sha256:" + strings.Repeat("b", 64)},
		},
	}
	for _, m := range mutate {
		m(class)
	}
	return class
}

// testBridge is a standalone bridge; testProfileCR names it.
func testBridge(mutate ...func(*multicavaxv1alpha1.MulticaAXBridge)) *multicavaxv1alpha1.MulticaAXBridge {
	br := &multicavaxv1alpha1.MulticaAXBridge{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "workspace-1",
			Namespace:  testNamespace,
			UID:        "bridge-uid",
			Generation: 1,
		},
		Spec: multicavaxv1alpha1.MulticaAXBridgeSpec{
			BridgeClassName: testClassName,
			Standalone: &multicavaxv1alpha1.StandaloneConnection{
				ServerURL:      "https://multica.example.com",
				WorkspaceID:    "ws-demo-1",
				TokenSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "workspace-token"},
			},
			AgentServerKeySecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "workspace-server-key"},
		},
		// What resolveSecrets records, for tests that render directly.
		Status: multicavaxv1alpha1.MulticaAXBridgeStatus{WorkspaceID: "ws-demo-1"},
	}
	for _, m := range mutate {
		m(br)
	}
	return br
}

// forBridge points a profile at the named bridge.
func forBridge(name string) func(*multicavaxv1alpha1.MulticaAXProfile) {
	return func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.BridgeRef.Name = name }
}

// testEndpointCR is an OpenAI chat endpoint with a static catalog (OpenCode only).
func testEndpointCR(name string, mutate ...func(*multicavaxv1alpha1.MulticaAXModelEndpoint)) *multicavaxv1alpha1.MulticaAXModelEndpoint {
	e := &multicavaxv1alpha1.MulticaAXModelEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Generation: 1},
		Spec: multicavaxv1alpha1.MulticaAXModelEndpointSpec{
			Type:    multicavaxv1alpha1.ModelEndpointOpenAIChat,
			BaseURL: "https://" + name + ".example.com/v1",
			Models:  []multicavaxv1alpha1.EndpointModel{{ID: "claude-sonnet-4", Label: "Claude Sonnet 4"}},
		},
	}
	for _, m := range mutate {
		m(e)
	}
	return e
}

// anthropicEndpointCR is an Anthropic endpoint (every harness but Codex).
func anthropicEndpointCR(name string) *multicavaxv1alpha1.MulticaAXModelEndpoint {
	return testEndpointCR(name, func(e *multicavaxv1alpha1.MulticaAXModelEndpoint) {
		e.Spec.Type, e.Spec.BaseURL = multicavaxv1alpha1.ModelEndpointAnthropic, ""
	})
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

// testSecrets are the Secrets testBridge references, with default keys.
func testSecrets() []client.Object {
	return []client.Object{
		testSecret("workspace-token", map[string]string{"token": "pat-123"}),
		testSecret("workspace-server-key", map[string]string{"key": testServerKey}),
		testSecret("short-server-key", map[string]string{"key": testServerKey[:31]}),
		testSecret("padded-short-server-key", map[string]string{"key": "  " + testServerKey[:31] + "\n\n\n\n"}),
		testSecret("padded-token-key", map[string]string{"key": "pat-123\n"}),
	}
}

func testProfileCR(name string, mutate ...func(*multicavaxv1alpha1.MulticaAXProfile)) *multicavaxv1alpha1.MulticaAXProfile {
	p := &multicavaxv1alpha1.MulticaAXProfile{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Spec: multicavaxv1alpha1.MulticaAXProfileSpec{
			BridgeRef:      multicavaxv1alpha1.LocalObjectReference{Name: "workspace-1"},
			ModelEndpoints: []multicavaxv1alpha1.LocalObjectReference{{Name: "gw"}},
			DefaultModel:   "gw/claude-sonnet-4",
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
			AgentConfig: &multicavaxv1alpha1.AgentConfig{OpenCode: &apiextensionsv1.JSON{Raw: []byte(`{"theme":"dark"}`)}},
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
	return &adoptResult{
		Profiles:  map[string]config.Profile{"main": configProfileFromCR(testProfileCR("main"))},
		Endpoints: map[string]config.ModelEndpoint{"gw": configEndpointFromCR(testEndpointCR("gw"))},
		Bindings: map[string]config.Binding{"agent-1": {
			Credentials: []config.HostCredential{{Host: "git.internal.example", Header: "X-Git-Token", Prefix: new("Token ")}},
		}},
	}
}

func testEndpoints() map[string]*multicavaxv1alpha1.MulticaAXModelEndpoint {
	return map[string]*multicavaxv1alpha1.MulticaAXModelEndpoint{"gw": testEndpointCR("gw"), "anthropic": anthropicEndpointCR("anthropic")}
}

// testAdoptionWithProfile is testAdoption with the "main" profile CR mutated.
func testAdoptionWithProfile(mutate ...func(*multicavaxv1alpha1.MulticaAXProfile)) *adoptResult {
	adopted := testAdoption()
	p := testProfileCR("main", mutate...)
	adopted.Profiles["main"] = configProfileFromCR(p)
	clear(adopted.Endpoints)
	for _, ref := range p.Spec.ModelEndpoints {
		if e, ok := testEndpoints()[ref.Name]; ok {
			adopted.Endpoints[ref.Name] = configEndpointFromCR(e)
		}
	}
	return adopted
}

// onAnthropic moves a profile to the "anthropic" endpoint.
func onAnthropic(p *multicavaxv1alpha1.MulticaAXProfile) {
	p.Spec.ModelEndpoints = []multicavaxv1alpha1.LocalObjectReference{{Name: "anthropic"}}
	p.Spec.DefaultModel = ""
}

func testCredentialsCR(agentID string, mutate ...func(*multicavaxv1alpha1.MulticaAXAgentCredentials)) *multicavaxv1alpha1.MulticaAXAgentCredentials {
	cr := &multicavaxv1alpha1.MulticaAXAgentCredentials{
		ObjectMeta: metav1.ObjectMeta{Name: "cred-" + agentID, Namespace: testNamespace},
		Spec: multicavaxv1alpha1.MulticaAXAgentCredentialsSpec{
			AgentID: agentID,
			Credentials: []multicavaxv1alpha1.HostCredential{{
				Host:   "git.internal.example",
				Header: "X-Git-Token",
				Prefix: new("Token "),
			}},
		},
	}
	for _, m := range mutate {
		m(cr)
	}
	return cr
}

// testScheme registers the multica-ax.dev types and, unstructured, the
// multica-operator.dev kinds a managed bridge uses.
func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, multicavaxv1alpha1.AddToScheme(scheme))
	for _, gvk := range []schema.GroupVersionKind{multicaTokenGVK, multicaServerGVK, multicaServiceAccountGVK, multicaAgentGVK, multicaRuntimeGVK} {
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		scheme.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return scheme
}

// newTestReconciler builds a fake-client reconciler over objs plus the
// Secrets testBridge references, the class and the "gw" endpoint.
func newTestReconciler(t *testing.T, objs ...client.Object) (*MulticaAXBridgeReconciler, client.Client) {
	t.Helper()
	scheme := testScheme(t)
	c := withIndexes(fake.NewClientBuilder().WithScheme(scheme)).
		WithStatusSubresource(statusKinds()...).
		WithObjects(append(append(testSecrets(), testClass(), testEndpointCR("gw")), objs...)...).
		Build()
	r := &MulticaAXBridgeReconciler{
		Client:           c,
		APIReader:        c,
		Scheme:           scheme,
		BridgeImage:      "manager-bridge:default",
		DefaultTaskImage: "manager-task@sha256:" + strings.Repeat("c", 64),
		NewRuntimeAPI:    func(string, string) RuntimeAPI { return &fakeRuntimeAPI{visibility: map[string]string{}} },
	}
	withProviderPolicy(r, false)
	return r, c
}

func withIndexes(b *fake.ClientBuilder) *fake.ClientBuilder {
	for field, fn := range indexers {
		b = b.WithIndex(&multicavaxv1alpha1.MulticaAXProfile{}, field, fn)
	}
	return b
}

func statusKinds() []client.Object {
	return []client.Object{
		&multicavaxv1alpha1.MulticaAXBridge{}, &multicavaxv1alpha1.MulticaAXBridgeClass{},
		&multicavaxv1alpha1.MulticaAXProfile{}, &multicavaxv1alpha1.MulticaAXModelEndpoint{},
		&multicavaxv1alpha1.MulticaAXAgentCredentials{}, &appsv1.Deployment{},
	}
}

func reconcileOK(t *testing.T, r *MulticaAXBridgeReconciler, br *multicavaxv1alpha1.MulticaAXBridge) {
	t.Helper()
	_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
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

func TestReconcileCreatesWorker(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testCredentialsCR("agent-1"))
	reconcileOK(t, r, br)

	dep := workerDeployment(t, c, br)
	require.Equal(t, "multica-ax-workspace-1", dep.Name)
	require.Equal(t, int32(1), *dep.Spec.Replicas)
	require.Equal(t, appsv1.RecreateDeploymentStrategyType, dep.Spec.Strategy.Type)
	require.Equal(t, dep.Spec.Selector.MatchLabels, dep.Spec.Template.Labels)
	require.NotEmpty(t, dep.Spec.Template.Annotations[templateHashAnnotation])
	requireOwner(t, br, dep.OwnerReferences)

	container := dep.Spec.Template.Spec.Containers[0]
	require.Equal(t, testClass().Spec.Bridge.Image, container.Image)
	require.Equal(t, []string{"--config", "/etc/multica-ax/config.json"}, container.Args)
	require.Equal(t, corev1.TerminationMessageFallbackToLogsOnError, container.TerminationMessagePolicy)

	env := workerEnv(t, c, br)
	require.Equal(t, "ws-demo-1", env["MULTICA_WORKSPACE_ID"].Value)
	require.Equal(t, testNamespace, env["CREDENTIAL_NAMESPACE"].Value)
	for name, want := range map[string]string{
		tokenEnvName:     "workspace-token/token",
		serverKeyEnvName: "workspace-server-key/key",
	} {
		e := env[name]
		require.Empty(t, e.Value, "%s must not be rendered as a literal", name)
		require.Equal(t, want, e.ValueFrom.SecretKeyRef.Name+"/"+e.ValueFrom.SecretKeyRef.Key)
	}

	var secret corev1.Secret
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: configSecretName(workerName(br.Name))}, &secret))
	requireOwner(t, br, secret.OwnerReferences)
	require.NotEmpty(t, secret.Data[workerpod.ConfigFile])
	require.NotContains(t, string(secret.Data[workerpod.ConfigFile]), "pat-123")
	require.NotContains(t, string(secret.Data[workerpod.ConfigFile]), testServerKey)

	got := currentBridge(t, c, br)
	require.Equal(t, br.Generation, got.Status.ObservedGeneration)
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: testNamespace, Name: dep.Name}, got.Status.WorkerDeployment)
	require.Equal(t, "spiffe://cluster.local/ns/"+testNamespace+"/sa/multica-ax-workspace-1", got.Status.WorkerSPIFFEID)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message, "0/1 replicas ready")

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: dep.Namespace, Name: dep.Name + "-abc", Labels: dep.Spec.Selector.MatchLabels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "bridge", Image: "x"}}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: "bridge", RestartCount: 3,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 1, Message: "starting\n" + `{"time":"t","level":"ERROR","msg":"open journal","error":"directory is locked by another process"}` + "\n",
			}},
		}}},
	}
	require.NoError(t, c.Create(ctx, pod))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"0/1 replicas ready; worker container restart-looping (exit 1): open journal: directory is locked by another process")
	require.NoError(t, c.Delete(ctx, pod))

	dep.Status.ReadyReplicas = 1
	require.NoError(t, c.Status().Update(ctx, dep))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"waiting for the worker to register its runtimes (0 of 1 known)", "a ready Deployment is not Ready until the runtimes register")
}

func TestWorkspaceIDFromTokenSecret(t *testing.T) {
	ctx := context.Background()
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Standalone.WorkspaceID = ""
		br.Status = multicavaxv1alpha1.MulticaAXBridgeStatus{}
	})
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonSecretUnavailable).Message,
		`Secret "workspace-token" has no key "workspaceID"`)
	err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: workerName(br.Name)}, &appsv1.Deployment{})
	require.True(t, apierrors.IsNotFound(err), "no worker without a workspace ID")

	token := testSecret("workspace-token", nil)
	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-from-secret") })
	reconcileOK(t, r, br)
	require.Equal(t, "ws-from-secret", workerEnv(t, c, br)["MULTICA_WORKSPACE_ID"].Value)
	require.Equal(t, "ws-from-secret", currentBridge(t, c, br).Status.WorkspaceID)

	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-other") })
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message,
		`workspace ID changed from "ws-from-secret" to "ws-other"`)
	require.Equal(t, "ws-from-secret", workerEnv(t, c, br)["MULTICA_WORKSPACE_ID"].Value, "the worker is not re-keyed")
}

// A reconcile that fails after reading the token Secret must not pin its
// workspace ID: only an ensured worker records it.
func TestFailedRenderDoesNotRecordWorkspaceID(t *testing.T) {
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
		br.Spec.Standalone.WorkspaceID = ""
		br.Status = multicavaxv1alpha1.MulticaAXBridgeStatus{}
	})
	token := testSecret("workspace-token", nil)
	r, c := newTestReconciler(t, br)
	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-wrong") })
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonNoProfiles)
	require.Empty(t, currentBridge(t, c, br).Status.WorkspaceID)

	updateObject(t, c, token, func() { token.Data["workspaceID"] = []byte("ws-right") })
	require.NoError(t, c.Create(context.Background(), testProfileCR("main")))
	reconcileOK(t, r, br)
	require.Equal(t, "ws-right", currentBridge(t, c, br).Status.WorkspaceID)
}

func TestMissingClass(t *testing.T) {
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.BridgeClassName = "ghost" })
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonClassUnavailable).Message,
		`MulticaAXBridgeClass "ghost" not found`)
}

// Profiles that name the bridge render with their endpoints, one runtime per
// harness; a non-Accepted one is left out and reported.
func TestProfilesRenderRuntimes(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	other := testProfileCR("other", func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.ModelEndpoints = []multicavaxv1alpha1.LocalObjectReference{{Name: "anthropic"}}
		p.Spec.DefaultModel = ""
		p.Spec.DisplayName = "Reviewer"
		p.Spec.AgentConfig = &multicavaxv1alpha1.AgentConfig{ClaudeCode: &apiextensionsv1.JSON{Raw: []byte(`{"model":"x"}`)}}
		p.Spec.DefaultModels = map[multicavaxv1alpha1.Harness]string{multicavaxv1alpha1.HarnessClaudeCode: "anthropic/claude-opus-4"}
	})
	other.Spec.TaskImage = "ghcr.io/x/actor:latest"
	r, c := newTestReconciler(t, br, testProfileCR("main"), other, testProfileCR("unused", forBridge("elsewhere")),
		testEndpointCR("idle"), anthropicEndpointCR("anthropic"))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"MulticaAXProfiles left out because they are not Accepted (their MulticaRuntimes are kept): other (InvalidSpec)")
	cfg := workerConfig(t, c, br)
	require.Equal(t, []string{"main"}, slices.Sorted(maps.Keys(cfg.Profiles)))
	require.Equal(t, []string{"gw"}, slices.Sorted(maps.Keys(cfg.Endpoints)), "only referenced endpoints are rendered")

	updateObject(t, c, other, func() { other.Spec.TaskImage = "" })
	reconcileOK(t, r, br)
	cfg = workerConfig(t, c, br)
	require.Equal(t, []string{"main", "other"}, slices.Sorted(maps.Keys(cfg.Profiles)))
	require.Equal(t, []string{"anthropic", "gw"}, slices.Sorted(maps.Keys(cfg.Endpoints)))
	require.JSONEq(t, `{"type":"anthropic","auth":{},"models":[{"id":"claude-sonnet-4","label":"Claude Sonnet 4"}]}`, string(cfg.Endpoints["anthropic"]))
	var rendered config.Profile
	require.NoError(t, json.Unmarshal(cfg.Profiles["other"], &rendered))
	require.Equal(t, "Reviewer", rendered.DisplayName)
	require.Equal(t, []string{"anthropic"}, rendered.ModelEndpoints)
	require.Equal(t, map[string]string{"claude-code": "anthropic/claude-opus-4"}, rendered.DefaultModels)
	require.JSONEq(t, `{"model":"x"}`, string(rendered.AgentConfig["claude-code"]))

	in, err := r.render(ctx, currentBridge(t, c, br))
	require.NoError(t, err)
	var got []string
	for _, n := range in.Render.Runtimes {
		got = append(got, n.Profile+"/"+n.Harness+"/"+n.Provider)
	}
	require.Equal(t, []string{"main/opencode/opencode", "other/claude-code/claude", "other/opencode/opencode"}, got)
}

// Without an Accepted profile the worker is removed until one names the bridge.
func TestNoProfilesRemovesWorker(t *testing.T) {
	br := testBridge()
	main := testProfileCR("main")
	r, c := newTestReconciler(t, br, main)
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)

	updateObject(t, c, main, func() { main.Spec.TaskImage = "ghcr.io/x/actor:latest" })
	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonNoProfiles).Message
	require.Contains(t, msg, "no Accepted MulticaAXProfile names this bridge in spec.bridgeRef; not Accepted: main (InvalidSpec)")
	require.Contains(t, msg, revokeScope(multicavaxv1alpha1.ReasonNoProfiles))
	requireGone(t, c, dep)
	require.Nil(t, currentBridge(t, c, br).Status.WorkerDeployment)

	updateObject(t, c, main, func() { main.Spec.TaskImage = "" })
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
	workerDeployment(t, c, br)
}

// A deleted endpoint may be recreated (GitOps), so the worker is kept rather
// than drained.
func TestMissingEndpointLeavesWorker(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	hash := workerHash(t, c, br)

	gw := testEndpointCR("gw")
	require.NoError(t, c.Delete(ctx, gw))
	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonEndpointUnavailable).Message
	require.Contains(t, msg, `MulticaAXProfile main: spec.modelEndpoints names MulticaAXModelEndpoint "gw", which does not exist`)
	require.Contains(t, msg, "the worker is left unchanged until the missing objects exist or the references are removed")
	require.Equal(t, hash, workerHash(t, c, br), "the only profile's missing endpoint does not drain the worker")

	require.NoError(t, c.Create(ctx, testEndpointCR("gw")))
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
	require.Equal(t, hash, workerHash(t, c, br))
}

// TestInputErrorsLeaveWorkerUntouched: every user-fixable input error sets
// Ready=False with its reason and never modifies an existing worker.
func TestInputErrorsLeaveWorkerUntouched(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(br *multicavaxv1alpha1.MulticaAXBridge)
		reason string
		msg    string
	}{
		{
			name: "missing key ref (object created before the field was required)",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.AgentServerKeySecretRef = multicavaxv1alpha1.SecretKeySelector{}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.agentServerKeySecretRef.name is required",
		},
		{
			name:   "missing Secret",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.AgentServerKeySecretRef.Name = "absent" },
			reason: multicavaxv1alpha1.ReasonSecretUnavailable,
			msg:    `Secret "absent" not found`,
		},
		{
			name:   "missing key",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.AgentServerKeySecretRef.Key = "absent" },
			reason: multicavaxv1alpha1.ReasonSecretUnavailable,
			msg:    `has no key "absent"`,
		},
		{
			name: "key resolves to the Multica token",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.AgentServerKeySecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "workspace-token", Key: "token"}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "same value as spec.standalone.tokenSecretRef",
		},
		{
			name: "key resolves to the Multica token with whitespace",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.AgentServerKeySecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "padded-token-key", Key: "key"}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "same value as spec.standalone.tokenSecretRef",
		},
		{
			name: "short key",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.AgentServerKeySecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "short-server-key", Key: "key"}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "at least 32 bytes",
		},
		{
			name: "key padded with whitespace past the minimum",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.AgentServerKeySecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "padded-short-server-key", Key: "key"}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "at least 32 bytes",
		},
		{
			name: "plaintext server URL",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.Standalone.ServerURL = "http://multica.example.com"
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.standalone.serverURL",
		},
		{
			name: "loopback server URL",
			mutate: func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.Standalone.ServerURL = "http://127.0.0.1:8080"
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "the bridge runs in a pod and needs a server URL it can reach",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			br := testBridge()
			r, c := newTestReconciler(t, br, testProfileCR("main"), testProfileCR("fresh", forBridge("fresh")))

			fresh := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Name = "fresh" })
			tc.mutate(fresh)
			require.NoError(t, c.Create(context.Background(), fresh))
			reconcileOK(t, r, fresh)
			ready := requireReady(t, c, fresh, metav1.ConditionFalse, tc.reason)
			require.Contains(t, ready.Message, tc.msg)
			var deps appsv1.DeploymentList
			require.NoError(t, c.List(context.Background(), &deps, client.InNamespace(testNamespace)))
			require.Empty(t, deps.Items, "no worker may be created from invalid input")

			reconcileOK(t, r, br)
			version := workerDeployment(t, c, br).ResourceVersion
			updateObject(t, c, br, func() { tc.mutate(br) })
			reconcileOK(t, r, br)
			requireReady(t, c, br, metav1.ConditionFalse, tc.reason)
			require.Equal(t, version, workerDeployment(t, c, br).ResourceVersion, "invalid input must not churn the worker")
		})
	}
}

// TestClassErrorsLeaveWorkerUntouched: an invalid class change is reported on
// its runtimes without touching their workers.
func TestClassErrorsLeaveWorkerUntouched(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*multicavaxv1alpha1.MulticaAXBridgeClass)
		reason string
		msg    string
	}{
		{
			name: "postgres journal without its Secret",
			mutate: func(c *multicavaxv1alpha1.MulticaAXBridgeClass) {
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
			mutate: func(c *multicavaxv1alpha1.MulticaAXBridgeClass) { c.Spec.Tasks.Image = "ghcr.io/x/actor:latest" },
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "must be pinned by a sha256 digest",
		},
		{
			name: "zero run deadline",
			mutate: func(c *multicavaxv1alpha1.MulticaAXBridgeClass) {
				c.Spec.Tasks.RunDeadline = &metav1.Duration{}
			},
			reason: multicavaxv1alpha1.ReasonInvalidSpec,
			msg:    "spec.tasks.runDeadline must be positive",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			br := testBridge()
			r, c := newTestReconciler(t, br, testProfileCR("main"))
			reconcileOK(t, r, br)
			version := workerDeployment(t, c, br).ResourceVersion

			class := testClass()
			updateObject(t, c, class, func() { tc.mutate(class) })
			reconcileOK(t, r, br)
			require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, tc.reason).Message, tc.msg)
			require.Equal(t, version, workerDeployment(t, c, br).ResourceVersion, "an invalid class must not churn the worker")
		})
	}
}

func TestInputChangesRollWorker(t *testing.T) {
	ctx := context.Background()
	profile := testProfileCR("main")
	creds := testCredentialsCR("agent-1")
	class := testClass()
	br := testBridge()
	r, c := newTestReconciler(t, br, profile, creds)
	reconcileOK(t, r, br)

	version := workerDeployment(t, c, br).ResourceVersion
	statusVersion := currentBridge(t, c, br).ResourceVersion
	reconcileOK(t, r, br)
	require.Equal(t, version, workerDeployment(t, c, br).ResourceVersion, "an unchanged render must not write the Deployment")
	require.Equal(t, statusVersion, currentBridge(t, c, br).ResourceVersion, "an unchanged status must not be written")

	// The API server defaults pod template fields the render leaves unset;
	// those defaults must not read as drift.
	dep := workerDeployment(t, c, br)
	dep.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyAlways
	dep.Spec.Template.Spec.Containers[0].TerminationMessagePath = "/dev/termination-log"
	dep.Spec.Template.Spec.Containers[0].ImagePullPolicy = corev1.PullIfNotPresent
	require.NoError(t, c.Update(ctx, dep))
	version = workerDeployment(t, c, br).ResourceVersion
	reconcileOK(t, r, br)
	require.Equal(t, version, workerDeployment(t, c, br).ResourceVersion, "server-defaulted fields must not churn the Deployment")

	changes := map[string]func(){
		"spec": func() { updateObject(t, c, br, func() { br.Spec.MaxConcurrency = 7 }) },
		"class": func() {
			updateObject(t, c, class, func() { class.Spec.Tasks.RunDeadline = &metav1.Duration{Duration: 2 * time.Hour} })
		},
		"profile": func() {
			updateObject(t, c, profile, func() { profile.Spec.DefaultModel = "gw/other-model" })
		},
		"endpoint": func() {
			e := testEndpointCR("gw")
			updateObject(t, c, e, func() { e.Spec.Models = append(e.Spec.Models, multicavaxv1alpha1.EndpointModel{ID: "other-model"}) })
		},
		"credentials": func() {
			updateObject(t, c, creds, func() { creds.Spec.Credentials[0].Host = "second.internal.example" })
		},
		"server key": func() {
			require.NoError(t, c.Update(ctx, testSecret("workspace-server-key", map[string]string{"key": testServerKey + "-rotated"})))
		},
	}
	for _, input := range []string{"spec", "class", "profile", "endpoint", "credentials", "server key"} {
		before := workerHash(t, c, br)
		changes[input]()
		reconcileOK(t, r, br)
		require.NotEqual(t, before, workerHash(t, c, br), "a %s change must roll the worker", input)
	}
}

// Every agent credentials object in the namespace applies, whichever form
// names its agent; the bindings carry only credentials.
func TestAgentCredentialsIdentities(t *testing.T) {
	ctx := context.Background()
	byConfigMap := testCredentialsCR("from-configmap", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Spec.AgentID = ""
		cr.Spec.AgentIDFrom = &multicavaxv1alpha1.AgentIDSource{ConfigMapKeyRef: multicavaxv1alpha1.ConfigMapKeySelector{Name: "reviewer"}}
	})
	byRef := testCredentialsCR("from-agent", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Spec.AgentID = ""
		cr.Spec.AgentRef = &multicavaxv1alpha1.LocalObjectReference{Name: "coder"}
	})
	elsewhere := testCredentialsCR("agent-9", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) { cr.Namespace = "other" })
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testCredentialsCR("agent-1"), byConfigMap, byRef, elsewhere,
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "reviewer", Namespace: testNamespace}, Data: map[string]string{"agentID": "agent-2"}})

	reconcileOK(t, r, br)
	require.Equal(t, []string{"agent-1", "agent-2"}, bindingIDs(workerConfig(t, c, br)))
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"agent credentials waiting for their agent: cred-from-agent")

	agent := testMulticaObject(multicaAgentGVK, "coder", nil)
	require.NoError(t, c.Create(ctx, agent))
	reconcileOK(t, r, br)
	require.Len(t, bindingIDs(workerConfig(t, c, br)), 2, "a MulticaAgent without status.agentID is not resolved")

	updateObject(t, c, agent, func() { agent.Object["status"] = map[string]any{"agentID": "agent-3"} })
	reconcileOK(t, r, br)
	cfg := workerConfig(t, c, br)
	require.Equal(t, []string{"agent-1", "agent-2", "agent-3"}, bindingIDs(cfg))
	require.JSONEq(t, `{"credentials":[{"host":"git.internal.example","header":"X-Git-Token","prefix":"Token "}]}`, string(cfg.Bindings["agent-3"]),
		"a binding carries only credentials")
}

func TestAgentConflict(t *testing.T) {
	older := testCredentialsCR("agent-1", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Name = "older"
		cr.CreationTimestamp = metav1.NewTime(time.Unix(100, 0))
	})
	newer := testCredentialsCR("agent-1", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Name = "newer"
		cr.CreationTimestamp = metav1.NewTime(time.Unix(200, 0))
		cr.Spec.Credentials = nil
	})
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), older, newer)
	reconcileOK(t, r, br)
	require.Equal(t, []string{"agent-1"}, bindingIDs(workerConfig(t, c, br)))
	require.Contains(t, string(workerConfig(t, c, br).Bindings["agent-1"]), "git.internal.example", "the older credentials win")
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"left out because older ones cover the same agent: newer")
}

func TestWatchMapping(t *testing.T) {
	ctx := context.Background()
	main := testProfileCR("main")
	extra := testProfileCR("extra", forBridge("two"), func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.ModelEndpoints = append(p.Spec.ModelEndpoints, multicavaxv1alpha1.LocalObjectReference{Name: "solo"})
	})
	elsewhere := testProfileCR("main", func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Namespace = "other" })
	r, _ := newTestReconciler(t, main, extra, elsewhere)

	names := func(requests []reconcile.Request) []string {
		var out []string
		for _, req := range requests {
			require.Equal(t, testNamespace, req.Namespace)
			out = append(out, req.Name)
		}
		return out
	}
	require.Equal(t, []string{"two"}, names(bridgeOfProfile(ctx, extra)), "a profile maps to the bridge it names, which may not exist yet")
	require.ElementsMatch(t, []string{"workspace-1", "two"}, names(r.bridgesOfEndpoint(ctx, testEndpointCR("gw"))))
	require.Equal(t, []string{"two"}, names(r.bridgesOfEndpoint(ctx, testEndpointCR("solo"))), "a missing endpoint maps by name")
	require.Empty(t, r.bridgesOfEndpoint(ctx, testEndpointCR("unused")))
}

func TestPostgresDSNIsSecretRef(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testSecret("journal-dsn", map[string]string{"url": "postgres://u:p@db/x"}))
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.Journal = &multicavaxv1alpha1.JournalSpec{
			Type:     multicavaxv1alpha1.JournalPostgres,
			Postgres: &multicavaxv1alpha1.PostgresJournal{URLSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "journal-dsn"}},
		}
	})
	reconcileOK(t, r, br)

	env := workerEnv(t, c, br)
	dsn := env[postgresURLEnvName]
	require.Empty(t, dsn.Value)
	require.Equal(t, "journal-dsn/url", dsn.ValueFrom.SecretKeyRef.Name+"/"+dsn.ValueFrom.SecretKeyRef.Key, `the key defaults to "url"`)
	require.Equal(t, "postgres", env["JOURNAL_BACKEND"].Value)
	require.NotContains(t, env, "JOURNAL_PATH")
	require.False(t, slices.ContainsFunc(workerDeployment(t, c, br).Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "journal" }))
}

func TestManagerDefaultImages(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.Tasks.Image = ""
		class.Spec.Bridge.Image = ""
	})
	reconcileOK(t, r, br)
	require.Equal(t, "manager-bridge:default", workerDeployment(t, c, br).Spec.Template.Spec.Containers[0].Image)
	require.Equal(t, r.DefaultTaskImage, workerEnv(t, c, br)["AX_TASK_IMAGE"].Value)

	r.BridgeImage = ""
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message, "no worker image")
}

// withProviderPolicy wires r to a fake credential provider in ate-system,
// with its Deployment unless noDeployment.
func withProviderPolicy(r *MulticaAXBridgeReconciler, noDeployment bool) *k8sfake.Clientset {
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

func requirePolicyGrants(t *testing.T, r *MulticaAXBridgeReconciler, atespace string, namespaces ...string) {
	t.Helper()
	got, err := r.NamespacePolicy.Allowed(context.Background(), atespace)
	require.NoError(t, err)
	require.Equal(t, namespaces, got)
}

func TestNamespacePolicyGrantedAndProviderRestartedOnce(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	cs := withProviderPolicy(r, false)

	reconcileOK(t, r, br)
	requirePolicyGrants(t, r, deriveAtespace("ws-demo-1"), testNamespace)
	require.Equal(t, 1, providerRestarts(cs))
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)

	reconcileOK(t, r, br)
	require.Equal(t, 1, providerRestarts(cs), "an unchanged policy must not restart the provider")
}

func TestNamespacePolicySharedByBridges(t *testing.T) {
	shared := func(name, atespace string) *multicavaxv1alpha1.MulticaAXBridge {
		return testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
			br.Name, br.UID, br.Spec.Atespace = name, types.UID(name), atespace
		})
	}
	a, b, other := shared("a", "shared"), shared("b", "shared"), shared("c", "other")
	r, _ := newTestReconciler(t, a, b, other, testProfileCR("a", forBridge("a")), testProfileCR("b", forBridge("b")), testProfileCR("c", forBridge("c")))
	cs := withProviderPolicy(r, false)

	reconcileOK(t, r, a)
	reconcileOK(t, r, b)
	require.Equal(t, 1, providerRestarts(cs), "a bridge sharing a granted atespace must not restart the provider")
	reconcileOK(t, r, other)
	require.Equal(t, 2, providerRestarts(cs))
	requirePolicyGrants(t, r, "shared", testNamespace)
	requirePolicyGrants(t, r, "other", testNamespace)
}

func TestNamespacePolicyReadOnly(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	cs := withProviderPolicy(r, false)
	r.PolicyReadOnly = true

	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable).Message
	require.Contains(t, msg, "allowedNamespaces: ["+testNamespace+"]")
	for _, a := range cs.Actions() {
		require.Equal(t, "get", a.GetVerb(), "a read-only policy must not be written or the provider restarted")
	}

	r.PolicyReadOnly = false
	reconcileOK(t, r, br)
	r.PolicyReadOnly = true
	cs.ClearActions()
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
	require.Zero(t, providerRestarts(cs))
}

func TestNamespacePolicyFailures(t *testing.T) {
	t.Run("grant denied", func(t *testing.T) {
		br := testBridge()
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		cs := withProviderPolicy(r, false)
		cs.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "k8s-credential-provider-namespace-policy", nil)
		})
		reconcileOK(t, r, br)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable).Message, "forbidden")
		require.Zero(t, providerRestarts(cs))
	})
	t.Run("restart failed is retried", func(t *testing.T) {
		br := testBridge()
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		cs := withProviderPolicy(r, true)
		reconcileOK(t, r, br)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable).Message, "restarting the credential provider failed")

		_, err := cs.AppsV1().Deployments("ate-system").Create(context.Background(),
			&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "k8s-credential-provider"}}, metav1.CreateOptions{})
		require.NoError(t, err)
		cs.ClearActions()
		reconcileOK(t, r, br)
		requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending)
		reconcileOK(t, r, br)
		require.Equal(t, 1, providerRestarts(cs), "the failed restart is retried once")
	})
}

func requireOwner(t *testing.T, br *multicavaxv1alpha1.MulticaAXBridge, refs []metav1.OwnerReference) {
	t.Helper()
	require.Len(t, refs, 1)
	ref := refs[0]
	require.Equal(t, "MulticaAXBridge", ref.Kind)
	require.Equal(t, br.Name, ref.Name)
	require.Equal(t, br.UID, ref.UID)
	require.True(t, ptr.Deref(ref.Controller, false))
	require.True(t, ptr.Deref(ref.BlockOwnerDeletion, false))
}

func currentBridge(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) *multicavaxv1alpha1.MulticaAXBridge {
	t.Helper()
	var out multicavaxv1alpha1.MulticaAXBridge
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(br), &out))
	return &out
}

func requireReady(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	cond := meta.FindStatusCondition(currentBridge(t, c, br).Status.Conditions, multicavaxv1alpha1.ConditionReady)
	require.NotNil(t, cond)
	require.Equal(t, status, cond.Status, cond.Message)
	require.Equal(t, reason, cond.Reason, cond.Message)
	return cond
}

func workerAt(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) workerPlacement {
	t.Helper()
	var class multicavaxv1alpha1.MulticaAXBridgeClass
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Name: br.Spec.BridgeClassName}, &class))
	return placement(&class, br)
}

func workerDeployment(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) *appsv1.Deployment {
	t.Helper()
	p := workerAt(t, c, br)
	var dep appsv1.Deployment
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: p.Namespace, Name: p.Name}, &dep))
	return &dep
}

func workerHash(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) string {
	t.Helper()
	return workerDeployment(t, c, br).Spec.Template.Annotations[templateHashAnnotation]
}

func workerEnv(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) map[string]corev1.EnvVar {
	t.Helper()
	env := map[string]corev1.EnvVar{}
	for _, e := range workerDeployment(t, c, br).Spec.Template.Spec.Containers[0].Env {
		env[e.Name] = e
	}
	return env
}

type renderedConfig struct {
	Endpoints map[string]json.RawMessage `json:"model_endpoints"`
	Profiles  map[string]json.RawMessage `json:"provider_profiles"`
	Bindings  map[string]json.RawMessage `json:"agent_bindings"`
}

func workerConfig(t *testing.T, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) renderedConfig {
	t.Helper()
	var secret corev1.Secret
	p := workerAt(t, c, br)
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: p.Namespace, Name: p.configSecret()}, &secret))
	var out renderedConfig
	require.NoError(t, json.Unmarshal(secret.Data[workerpod.ConfigFile], &out))
	return out
}

// bindingIDs are the rendered agent IDs, sorted.
func bindingIDs(cfg renderedConfig) []string {
	return slices.Sorted(maps.Keys(cfg.Bindings))
}

// testMulticaObject is a multica-operator.dev object in the test namespace.
func testMulticaObject(gvk schema.GroupVersionKind, name string, spec map[string]any) *unstructured.Unstructured {
	u := newUnstructured(gvk)
	u.SetName(name)
	u.SetNamespace(testNamespace)
	if spec != nil {
		u.Object["spec"] = spec
	}
	return u
}

// optIn creates every missing credential Secret in credNS, allowing every
// namespace and host.
func optIn(t *testing.T, c client.Client, credNS string) {
	t.Helper()
	ctx := context.Background()
	var refs []credentialSecret
	var profiles multicavaxv1alpha1.MulticaAXProfileList
	require.NoError(t, c.List(ctx, &profiles))
	for i := range profiles.Items {
		p := &profiles.Items[i]
		endpoints, err := profileEndpoints(ctx, c, p)
		require.NoError(t, err)
		cfg, err := validateProfile(p, endpoints, credNS)
		require.NoError(t, err)
		refs = append(refs, profileSecrets(cfg, p.Name)...)
	}
	var creds multicavaxv1alpha1.MulticaAXAgentCredentialsList
	require.NoError(t, c.List(ctx, &creds))
	for i := range creds.Items {
		if id := creds.Items[i].Spec.AgentID; id != "" {
			refs = append(refs, credentialsSecrets(&creds.Items[i], id, credNS)...)
		}
	}
	for _, ref := range refs {
		s := testSecret(ref.Name, map[string]string{"token": "x"})
		s.Namespace = credNS
		s.Annotations = map[string]string{kube.AllowedNamespacesAnnotation: "*", kube.AllowedHostsAnnotation: "*"}
		if err := c.Create(ctx, s); !apierrors.IsAlreadyExists(err) {
			require.NoError(t, err)
		}
	}
}

func TestScaledToZeroWorkerIsLeftAlone(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testCredentialsCR("agent-1"))
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	require.Equal(t, int32(1), *dep.Spec.Replicas)

	updateObject(t, c, dep, func() { dep.Spec.Replicas = new(int32(0)) })
	reconcileOK(t, r, br)
	require.Equal(t, int32(0), *workerDeployment(t, c, br).Spec.Replicas, "a reconcile must not revert scale-to-0")
	require.Equal(t, fmt.Sprintf("worker Deployment %s is scaled to 0", dep.Name),
		requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message)

	before := workerHash(t, c, br)
	updateObject(t, c, br, func() { br.Spec.MaxConcurrency = 9 })
	reconcileOK(t, r, br)
	require.NotEqual(t, before, workerHash(t, c, br))
	require.Equal(t, int32(0), *workerDeployment(t, c, br).Spec.Replicas, "a template change must keep the user's replica count")
}

func TestWorkerScaledAboveOneIsClamped(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testCredentialsCR("agent-1"))
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	updateObject(t, c, dep, func() { dep.Spec.Replicas = new(int32(2)) })
	reconcileOK(t, r, br)
	require.Equal(t, int32(1), *workerDeployment(t, c, br).Spec.Replicas)
}

func TestWorkerCrashLoopIgnoresStalePods(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testCredentialsCR("agent-1"))
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	crashed := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: "old"}}
	mk := func(name string, state corev1.ContainerState, started, terminating bool) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: dep.Namespace, Name: name, Labels: dep.Spec.Selector.MatchLabels},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "bridge", Image: "x"}}},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "bridge", RestartCount: 2, State: state, LastTerminationState: crashed, Started: &started,
			}}},
		}
		if terminating {
			pod.Finalizers = []string{"test/hold"}
		}
		require.NoError(t, c.Create(ctx, pod))
		if terminating {
			require.NoError(t, c.Delete(ctx, pod))
		}
	}
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	mk("terminating", corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}, false, true)
	mk("started", running, true, false)
	require.Empty(t, r.workerCrashLoop(ctx, dep))

	// Running but not started (e.g. waiting on the journal lock) after a crash still counts.
	mk("starting", running, false, false)
	require.Equal(t, "; worker container restart-looping (exit 1): old", r.workerCrashLoop(ctx, dep))
}

func TestLastLineRendersSlogJSON(t *testing.T) {
	require.Equal(t, "open journal: locked", lastLine("x\n"+`{"time":"t","level":"ERROR","msg":"open journal","error":"locked"}`+"\n", 300))
	require.Equal(t, "starting", lastLine(`{"time":"t","level":"INFO","msg":"starting"}`, 300))
	require.Equal(t, "plain text", lastLine("plain text", 300))
}

const testServerKey = "server-key-0123456789abcdef-0123456789"
