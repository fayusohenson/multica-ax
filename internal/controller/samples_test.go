package controller

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
)

// TestSamples decodes config/samples strictly and reconciles every sample
// bridge: the samples must render a config the worker's loader accepts. The
// managed sample gets the multica-operator objects its comments describe.
func TestSamples(t *testing.T) {
	scheme := testScheme(t)
	decoder := serializer.NewCodecFactory(scheme, serializer.EnableStrict).UniversalDeserializer()

	files, err := filepath.Glob("../../config/samples/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	var objs []client.Object
	var bridges []*multicavaxv1alpha1.MulticaAXBridge
	for _, file := range files {
		data, err := os.ReadFile(file)
		require.NoError(t, err)
		for doc := range bytes.SplitSeq(data, []byte("\n---\n")) {
			obj, _, err := decoder.Decode(doc, nil, nil)
			require.NoError(t, err, file)
			// The API server folds stringData into data; the fake client does not.
			if secret, ok := obj.(*corev1.Secret); ok {
				secret.Data = map[string][]byte{}
				for k, v := range secret.StringData {
					secret.Data[k] = []byte(v)
				}
			}
			cobj := obj.(client.Object)
			objs = append(objs, cobj)
			if br, ok := obj.(*multicavaxv1alpha1.MulticaAXBridge); ok {
				bridges = append(bridges, br)
			}
		}
	}
	require.NotEmpty(t, bridges)

	const managedNS = "multica-managed"
	inManaged := func(u *unstructured.Unstructured) client.Object { u.SetNamespace(managedNS); return u }
	token := inManaged(testMulticaObject(multicaTokenGVK, "bridge", map[string]any{
		"serverRef": map[string]any{"name": "multica"}, "workspaceRef": map[string]any{"name": "demo"},
		"name": "multica-ax bridge", "secretName": "bridge-token",
	}))
	server := testMulticaObject(multicaServerGVK, "multica", nil)
	server.Object["status"] = map[string]any{"publicURL": "https://multica.example.com"}
	agent := testMulticaObject(multicaAgentGVK, "reviewer", nil)
	agent.Object["status"] = map[string]any{"agentID": "agent-managed"}
	tokenSecret := testSecret("bridge-token", map[string]string{"token": "PLACEHOLDER", "workspaceID": "ws-demo-2"})
	tokenSecret.Namespace = managedNS
	objs = append(objs, token, inManaged(server), inManaged(agent), tokenSecret)

	c := withIndexes(fake.NewClientBuilder().WithScheme(scheme)).
		WithStatusSubresource(statusKinds()...).WithObjects(objs...).Build()
	r := &MulticaAXBridgeReconciler{Client: c, APIReader: c, Scheme: scheme, BridgeImage: "bridge",
		NewRuntimeAPI: func(string, string) RuntimeAPI { return &fakeRuntimeAPI{visibility: map[string]string{}} }}
	withProviderPolicy(r, false)
	want := map[string][]string{
		"workspace-ws-demo-1": {"agent-1", "agent-reviewer"},
		"workspace-demo":      {"agent-managed"},
	}
	workerNamespaces := map[string]string{"workspace-ws-demo-1": "multica-system", "workspace-demo": "multica-workers"}
	runtimes := map[string]int{"workspace-ws-demo-1": 5, "workspace-demo": 1}
	for _, br := range bridges {
		_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		ready := requireReady(t, c, br, "False", multicavaxv1alpha1.ReasonPending)
		require.NotContains(t, ready.Message, "waiting for their agent")
		require.NotContains(t, ready.Message, "not Accepted")
		require.Equal(t, want[br.Name], bindingIDs(workerConfig(t, c, br)), br.Name)
		require.Equal(t, workerNamespaces[br.Name], workerDeployment(t, c, br).Namespace, br.Name)
		in, err := r.render(context.Background(), br)
		require.NoError(t, err)
		require.Len(t, in.Render.Runtimes, runtimes[br.Name], br.Name)
	}
	// The name the managed sample's MulticaAgent binds to.
	name := multicaRuntimeName("workspace-demo", "claude-code", "claude-code")
	require.Equal(t, "workspace-demo-claude-code-claude-code-e200ca5a", name)
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: managedNS, Name: name}, newUnstructured(multicaRuntimeGVK)))
}
