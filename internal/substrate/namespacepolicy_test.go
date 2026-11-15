package substrate

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

func policyConfigMap(t *testing.T, doc string) *corev1.ConfigMap {
	t.Helper()
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: namespacePolicyConfigMap, Namespace: namespacePolicyNamespace},
		Data:       map[string]string{namespacePolicyKey: doc},
	}
}

func TestNamespacePolicyAbsent(t *testing.T) {
	p := NewK8sNamespacePolicy(fake.NewSimpleClientset(), namespacePolicyNamespace)
	_, err := p.Allowed(context.Background(), "ate")
	require.ErrorIs(t, err, ErrNotFound)
}

// The provider namespace is configurable; empty falls back to the ate-system default.
func TestNamespacePolicyCustomProviderNamespace(t *testing.T) {
	cs := fake.NewSimpleClientset()
	p := NewK8sNamespacePolicy(cs, "substrate-ops")

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))

	cm, err := cs.CoreV1().ConfigMaps("substrate-ops").Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, cm.Data[namespacePolicyKey], "creds")

	pd := NewK8sNamespacePolicy(cs, "  ")
	require.NoError(t, pd.EnsureAllowed(context.Background(), "ate2", "creds2"))
	_, err = cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err, "an empty provider namespace must default to ate-system")
}

func TestNamespacePolicyEnsureCreatesConfigMap(t *testing.T) {
	cs := fake.NewSimpleClientset()
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))

	cm, err := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err)
	doc := cm.Data[namespacePolicyKey]
	require.Contains(t, doc, "policies:")
	require.Contains(t, doc, "atespace: ate")
	require.Contains(t, doc, "allowedNamespaces:")
	require.Contains(t, doc, "- creds")

	allowed, err := p.Allowed(context.Background(), "ate")
	require.NoError(t, err)
	require.Equal(t, []string{"creds"}, allowed)

	// Idempotent: a second ensure does not duplicate the namespace.
	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))
	allowed, err = p.Allowed(context.Background(), "ate")
	require.NoError(t, err)
	require.Equal(t, []string{"creds"}, allowed)
}

func TestNamespacePolicyMergesAndPreservesOtherEntries(t *testing.T) {
	existing := `policies:
- atespace: other
  allowedNamespaces:
  - other-ns
- atespace: ate
  allowedNamespaces:
  - old-ns
`
	cs := fake.NewSimpleClientset(policyConfigMap(t, existing))
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))
	require.NoError(t, p.EnsureAllowed(context.Background(), "newspace", "new-ns"))

	cm, err := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err)
	var doc namespacePolicyDocument
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data[namespacePolicyKey]), &doc))
	require.Len(t, doc.Policies, 3)
	bySpace := map[string][]string{}
	for _, entry := range doc.Policies {
		bySpace[entry.Atespace] = entry.AllowedNamespaces
	}
	require.Equal(t, []string{"other-ns"}, bySpace["other"])
	require.Equal(t, []string{"old-ns", "creds"}, bySpace["ate"])
	require.Equal(t, []string{"new-ns"}, bySpace["newspace"])
}

func TestNamespacePolicyUnparseableIsHardError(t *testing.T) {
	cs := fake.NewSimpleClientset(policyConfigMap(t, "policies: [\n"))
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	err := p.EnsureAllowed(context.Background(), "ate", "creds")
	require.Error(t, err)
	require.Contains(t, err.Error(), "unparseable")

	cm, getErr := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, "policies: [\n", cm.Data[namespacePolicyKey])

	_, err = p.Allowed(context.Background(), "ate")
	require.ErrorContains(t, err, "unparseable")
}

func TestNamespacePolicyAllowsDottedAtespace(t *testing.T) {
	p := NewK8sNamespacePolicy(fake.NewSimpleClientset(), namespacePolicyNamespace)
	require.NoError(t, p.EnsureAllowed(context.Background(), "ate.example", "creds"))
	allowed, err := p.Allowed(context.Background(), "ate.example")
	require.NoError(t, err)
	require.Equal(t, []string{"creds"}, allowed)
}

// A Conflict from Update (a concurrent setup run rewrote the shared ConfigMap)
// must re-read and re-merge, never hard-fail; the other atespace survives.
func TestNamespacePolicyUpdateConflictRetries(t *testing.T) {
	existing := `policies:
- atespace: other
  allowedNamespaces:
  - other-ns
- atespace: ate
  allowedNamespaces:
  - old-ns
`
	cs := fake.NewSimpleClientset(policyConfigMap(t, existing))
	var conflicts atomic.Int32
	cs.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		if conflicts.Add(1) == 1 {
			return true, nil, k8serrors.NewConflict(
				schema.GroupResource{Resource: "configmaps"}, namespacePolicyConfigMap, errors.New("concurrent write"))
		}
		return false, nil, nil
	})
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))
	require.EqualValues(t, 2, conflicts.Load(), "the first update conflicts, the retry succeeds")

	allowed, err := p.Allowed(context.Background(), "ate")
	require.NoError(t, err)
	require.Equal(t, []string{"old-ns", "creds"}, allowed)
	other, err := p.Allowed(context.Background(), "other")
	require.NoError(t, err)
	require.Equal(t, []string{"other-ns"}, other)
}

func TestNamespacePolicyCreateRaceFallsThroughToMerge(t *testing.T) {
	cs := fake.NewSimpleClientset()
	competing := policyConfigMap(t, `policies:
- atespace: other
  allowedNamespaces:
  - other-ns
`)
	var injected bool
	cs.PrependReactor("create", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		if injected {
			return false, nil, nil
		}
		injected = true
		// Simulate a competing writer creating the ConfigMap between our Get
		// (NotFound) and Create (AlreadyExists).
		require.NoError(t, cs.Tracker().Add(competing))
		return true, nil, k8serrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, namespacePolicyConfigMap)
	})
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))

	// The existing document was merged, not overwritten.
	cm, err := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err)
	var doc namespacePolicyDocument
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data[namespacePolicyKey]), &doc))
	bySpace := map[string][]string{}
	for _, entry := range doc.Policies {
		bySpace[entry.Atespace] = entry.AllowedNamespaces
	}
	require.Equal(t, []string{"other-ns"}, bySpace["other"])
	require.Equal(t, []string{"creds"}, bySpace["ate"])

	allowed, err := p.Allowed(context.Background(), "ate")
	require.NoError(t, err)
	require.Equal(t, []string{"creds"}, allowed)
}

func TestNamespacePolicyCreateFailure(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewInternalError(errors.New("boom"))
	})
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)
	err := p.EnsureAllowed(context.Background(), "ate", "creds")
	require.Error(t, err)
}
