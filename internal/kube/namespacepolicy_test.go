package kube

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
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

const twoAtespacesPolicy = `policies:
- atespace: other
  allowedNamespaces:
  - other-ns
- atespace: ate
  allowedNamespaces:
  - old-ns
`

func policyConfigMap(doc string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: namespacePolicyConfigMap, Namespace: namespacePolicyNamespace},
		Data:       map[string]string{namespacePolicyKey: doc},
	}
}

// storedPolicy decodes the policy ConfigMap in namespace into atespace -> namespaces.
func storedPolicy(t *testing.T, cs kubernetes.Interface, namespace string) map[string][]string {
	t.Helper()
	cm, err := cs.CoreV1().ConfigMaps(namespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err)
	var doc namespacePolicyDocument
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data[namespacePolicyKey]), &doc))
	out := map[string][]string{}
	for _, entry := range doc.Policies {
		out[entry.Atespace] = entry.AllowedNamespaces
	}
	return out
}

func TestNamespacePolicyAbsent(t *testing.T) {
	p := NewK8sNamespacePolicy(fake.NewClientset(), namespacePolicyNamespace)
	_, err := p.Allowed(context.Background(), "ate")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestNamespacePolicyProviderNamespace(t *testing.T) {
	cs := fake.NewClientset()
	require.NoError(t, NewK8sNamespacePolicy(cs, "substrate-ops").EnsureAllowed(context.Background(), "ate", "creds"))
	require.Equal(t, map[string][]string{"ate": {"creds"}}, storedPolicy(t, cs, "substrate-ops"))

	require.NoError(t, NewK8sNamespacePolicy(cs, "  ").EnsureAllowed(context.Background(), "ate2", "creds2"))
	require.Equal(t, map[string][]string{"ate2": {"creds2"}}, storedPolicy(t, cs, namespacePolicyNamespace))
}

func TestNamespacePolicyEnsureCreatesConfigMap(t *testing.T) {
	ctx := context.Background()
	p := NewK8sNamespacePolicy(fake.NewClientset(), namespacePolicyNamespace)

	for range 2 { // idempotent
		require.NoError(t, p.EnsureAllowed(ctx, "ate.example", "creds"))
		allowed, err := p.Allowed(ctx, "ate.example")
		require.NoError(t, err)
		require.Equal(t, []string{"creds"}, allowed)
	}
}

func TestNamespacePolicyMergesAndPreservesOtherEntries(t *testing.T) {
	cs := fake.NewClientset(policyConfigMap(twoAtespacesPolicy))
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))
	require.NoError(t, p.EnsureAllowed(context.Background(), "newspace", "new-ns"))

	require.Equal(t, map[string][]string{
		"other":    {"other-ns"},
		"ate":      {"old-ns", "creds"},
		"newspace": {"new-ns"},
	}, storedPolicy(t, cs, namespacePolicyNamespace))
}

// A broken or case-mismatched document is never overwritten: writing back what
// decoded would drop other atespaces' grants.
func TestNamespacePolicyUnparseableIsHardError(t *testing.T) {
	for _, doc := range []string{
		"policies: [\n",
		"Policies: []\n",
		"policies:\n- atespace: ate\n  allowednamespaces: [a]\n",
	} {
		cs := fake.NewClientset(policyConfigMap(doc))
		p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

		require.ErrorContains(t, p.EnsureAllowed(context.Background(), "ate", "creds"), "unparseable", doc)
		_, err := p.Allowed(context.Background(), "ate")
		require.ErrorContains(t, err, "unparseable", doc)

		cm, err := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, doc, cm.Data[namespacePolicyKey])
	}
}

func TestNamespacePolicyUpdateConflictRetries(t *testing.T) {
	cs := fake.NewClientset(policyConfigMap(twoAtespacesPolicy))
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
	require.EqualValues(t, 2, conflicts.Load())
	require.Equal(t, map[string][]string{
		"other": {"other-ns"},
		"ate":   {"old-ns", "creds"},
	}, storedPolicy(t, cs, namespacePolicyNamespace))
}

func TestNamespacePolicyCreateRaceFallsThroughToMerge(t *testing.T) {
	cs := fake.NewClientset()
	competing := policyConfigMap("policies:\n- atespace: other\n  allowedNamespaces:\n  - other-ns\n")
	var injected bool
	cs.PrependReactor("create", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		if injected {
			return false, nil, nil
		}
		injected = true
		// A competing writer creates the ConfigMap between our Get and Create.
		require.NoError(t, cs.Tracker().Add(competing))
		return true, nil, k8serrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, namespacePolicyConfigMap)
	})
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	require.NoError(t, p.EnsureAllowed(context.Background(), "ate", "creds"))
	require.Equal(t, map[string][]string{
		"other": {"other-ns"},
		"ate":   {"creds"},
	}, storedPolicy(t, cs, namespacePolicyNamespace))
}

func TestNamespacePolicyCreateFailure(t *testing.T) {
	cs := fake.NewClientset()
	cs.PrependReactor("create", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewInternalError(errors.New("boom"))
	})
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)
	require.ErrorContains(t, p.EnsureAllowed(context.Background(), "ate", "creds"), "create namespace policy")
}

// axInstallPolicy is the document kind-up and `ax install` leave behind: a
// label-limited grant for AX's own atespace next to an unlimited one.
const axInstallPolicy = `policies:
- atespace: multica-it
  allowedNamespaces:
  - multica-system
- atespace: default
  allowedNamespaces:
  - ax-system
  - default
  secretSelector:
    matchLabels:
      ax.io/credential: "true"
`

func TestNamespacePolicySecretSelector(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset(policyConfigMap(axInstallPolicy))
	p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

	allowed, err := p.Allowed(ctx, "multica-it")
	require.NoError(t, err)
	require.Equal(t, []string{"multica-system"}, allowed)
	allowed, err = p.Allowed(ctx, "default")
	require.NoError(t, err)
	require.Empty(t, allowed, "a label-limited grant does not cover the bridge's unlabeled Secrets")

	require.NoError(t, p.EnsureAllowed(ctx, "default", "creds"))
	cm, err := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
	require.NoError(t, err)
	doc, err := parseNamespacePolicy(cm.Data[namespacePolicyKey])
	require.NoError(t, err)
	require.Len(t, doc.Policies, 3, "the selector-limited grant is kept and not widened")
	require.Equal(t, map[string]string{"ax.io/credential": "true"}, doc.Policies[1].SecretSelector.MatchLabels)
	require.Equal(t, []string{"ax-system", "default"}, doc.Policies[1].AllowedNamespaces)
	require.Equal(t, namespacePolicyEntry{Atespace: "default", AllowedNamespaces: []string{"creds"}}, doc.Policies[2])

	_, err = parseNamespacePolicy("policies:\n- atespace: a\n  allowedNamespaces: [b]\n  secretSelector:\n    matchlabels: {x: y}\n")
	require.ErrorContains(t, err, "secretSelector.matchlabels")
}
