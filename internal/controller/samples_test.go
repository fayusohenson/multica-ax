package controller

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
)

// TestSamples decodes config/samples strictly and reconciles every sample
// runtime: the samples must render a config the worker's loader accepts.
func TestSamples(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, multicavaxv1alpha1.AddToScheme(scheme))
	decoder := serializer.NewCodecFactory(scheme, serializer.EnableStrict).UniversalDeserializer()

	files, err := filepath.Glob("../../config/samples/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	var objs []client.Object
	var runtimes []*multicavaxv1alpha1.MulticaRuntime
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
			if rt, ok := obj.(*multicavaxv1alpha1.MulticaRuntime); ok {
				runtimes = append(runtimes, rt)
			}
		}
	}
	require.NotEmpty(t, runtimes)

	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(statusKinds()...).WithObjects(objs...).Build()
	r := &MulticaRuntimeReconciler{Client: c, Scheme: scheme, BridgeImage: "bridge"}
	for _, rt := range runtimes {
		_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
		require.NoError(t, err)
		ready := requireReady(t, c, rt, "False", multicavaxv1alpha1.ReasonPending)
		require.NotContains(t, ready.Message, "waiting for their agent")
		require.ElementsMatch(t, []string{"agent-1", "agent-reviewer"}, bindingIDs(workerConfig(t, c, rt)))
	}
}
