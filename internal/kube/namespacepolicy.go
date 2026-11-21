package kube

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"sigs.k8s.io/yaml"
)

// The namespace policy is a single ConfigMap the k8s.io credential provider
// reads at startup; the schema matches Substrate v1.0.0's
// cmd/credential-provider/kubernetes-secrets/nsauthz.go, including the
// secretSelector that `ax install` writes.
const (
	namespacePolicyNamespace = "ate-system"
	namespacePolicyConfigMap = "k8s-credential-provider-namespace-policy"
	namespacePolicyKey       = "namespace-policy.yaml"
)

// NamespacePolicy manages the credential provider's atespace -> namespace
// allow-list: the provider resolves a Secret only for atespaces allowed to
// read its namespace.
type NamespacePolicy interface {
	// Allowed returns the namespaces granted to atespace, or ErrNotFound when
	// the policy ConfigMap does not exist.
	Allowed(ctx context.Context, atespace string) ([]string, error)
	// EnsureAllowed grants atespace access to namespace, creating the policy
	// when absent and preserving every other entry. It refuses to overwrite
	// an unparseable document.
	EnsureAllowed(ctx context.Context, atespace, namespace string) error
}

type namespacePolicyDocument struct {
	Policies []namespacePolicyEntry `json:"policies"`
}

type namespacePolicyEntry struct {
	Atespace          string   `json:"atespace"`
	AllowedNamespaces []string `json:"allowedNamespaces"`
	// SecretSelector limits the grant to Secrets with these labels. Entries
	// for the same atespace are separate grants.
	SecretSelector *namespacePolicySecretSelector `json:"secretSelector,omitempty"`
}

type namespacePolicySecretSelector struct {
	MatchLabels map[string]string `json:"matchLabels,omitempty"`
}

type k8sNamespacePolicy struct {
	clientset kubernetes.Interface
	namespace string
}

// NewK8sNamespacePolicy returns a NamespacePolicy backed by clientset for the
// policy ConfigMap in namespace ("ate-system" when blank).
func NewK8sNamespacePolicy(clientset kubernetes.Interface, namespace string) NamespacePolicy {
	if strings.TrimSpace(namespace) == "" {
		namespace = namespacePolicyNamespace
	}
	return &k8sNamespacePolicy{clientset: clientset, namespace: namespace}
}

func (p *k8sNamespacePolicy) configMaps() typedcorev1.ConfigMapInterface {
	return p.clientset.CoreV1().ConfigMaps(p.namespace)
}

// Allowed implements NamespacePolicy.
func (p *k8sNamespacePolicy) Allowed(ctx context.Context, atespace string) ([]string, error) {
	cm, err := p.configMaps().Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		return nil, fmt.Errorf("kube: namespace policy: %w", ErrNotFound)
	case err != nil:
		return nil, fmt.Errorf("kube: get namespace policy: %w", err)
	}
	doc, err := parseNamespacePolicy(cm.Data[namespacePolicyKey])
	if err != nil {
		return nil, err
	}
	// Only unselected grants cover the unlabeled Secrets the bridge writes.
	var out []string
	for _, entry := range doc.Policies {
		if entry.Atespace == atespace && entry.SecretSelector == nil {
			for _, ns := range entry.AllowedNamespaces {
				if !slices.Contains(out, ns) {
					out = append(out, ns)
				}
			}
		}
	}
	return out, nil
}

// EnsureAllowed implements NamespacePolicy. The ConfigMap is shared by every
// atespace, so concurrent setup runs race; a lost race is retried.
func (p *k8sNamespacePolicy) EnsureAllowed(ctx context.Context, atespace, namespace string) error {
	return retryLostRace(ctx, "update namespace policy", func() (bool, error) {
		return p.ensureAllowedOnce(ctx, atespace, namespace)
	})
}

// ensureAllowedOnce performs one read-modify-write round, reporting
// done=false when a concurrent writer won.
func (p *k8sNamespacePolicy) ensureAllowedOnce(ctx context.Context, atespace, namespace string) (bool, error) {
	grant := namespacePolicyEntry{Atespace: atespace, AllowedNamespaces: []string{namespace}}
	cm, err := p.configMaps().Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		data, err := yaml.Marshal(namespacePolicyDocument{Policies: []namespacePolicyEntry{grant}})
		if err != nil {
			return false, fmt.Errorf("kube: marshal namespace policy: %w", err)
		}
		created := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: namespacePolicyConfigMap, Namespace: p.namespace},
			Data:       map[string]string{namespacePolicyKey: string(data)},
		}
		_, err = p.configMaps().Create(ctx, created, metav1.CreateOptions{})
		switch {
		case err == nil:
			return true, nil
		case !k8serrors.IsAlreadyExists(err):
			return false, fmt.Errorf("kube: create namespace policy: %w", err)
		}
		// Lost a create race: merge into the winner's document.
		cm, err = p.configMaps().Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("kube: get namespace policy: %w", err)
		}
	case err != nil:
		return false, fmt.Errorf("kube: get namespace policy: %w", err)
	}

	doc, err := parseNamespacePolicy(cm.Data[namespacePolicyKey])
	if err != nil {
		return false, err
	}
	i := slices.IndexFunc(doc.Policies, func(e namespacePolicyEntry) bool {
		return e.Atespace == atespace && e.SecretSelector == nil
	})
	switch {
	case i < 0:
		doc.Policies = append(doc.Policies, grant)
	case slices.Contains(doc.Policies[i].AllowedNamespaces, namespace):
		return true, nil
	default:
		doc.Policies[i].AllowedNamespaces = append(doc.Policies[i].AllowedNamespaces, namespace)
	}
	return p.update(ctx, cm, doc)
}

func (p *k8sNamespacePolicy) update(ctx context.Context, cm *corev1.ConfigMap, doc namespacePolicyDocument) (bool, error) {
	data, err := yaml.Marshal(doc)
	if err != nil {
		return false, fmt.Errorf("kube: marshal namespace policy: %w", err)
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[namespacePolicyKey] = string(data)
	if _, err := p.configMaps().Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		if k8serrors.IsConflict(err) {
			return false, nil
		}
		return false, fmt.Errorf("kube: update namespace policy: %w", err)
	}
	return true, nil
}

// parseNamespacePolicy decodes the policy document; blank is an empty policy.
// Decoding is strict because a misnamed key would decode to an empty document
// whose write-back deletes every other atespace's grants.
func parseNamespacePolicy(doc string) (namespacePolicyDocument, error) {
	var out namespacePolicyDocument
	if strings.TrimSpace(doc) == "" {
		return out, nil
	}
	if err := checkNamespacePolicyKeys(doc); err != nil {
		return namespacePolicyDocument{}, fmt.Errorf("kube: unparseable namespace policy: %w", err)
	}
	if err := yaml.UnmarshalStrict([]byte(doc), &out); err != nil {
		return namespacePolicyDocument{}, fmt.Errorf("kube: unparseable namespace policy: %w", err)
	}
	return out, nil
}

// checkNamespacePolicyKeys rejects keys that match the schema only
// case-insensitively, which sigs.k8s.io/yaml accepts even in strict mode.
func checkNamespacePolicyKeys(doc string) error {
	var raw any
	if err := yaml.Unmarshal([]byte(doc), &raw); err != nil {
		return err
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil // UnmarshalStrict reports the type error.
	}
	for k := range obj {
		if k != "policies" {
			return fmt.Errorf("unknown field %q", k)
		}
	}
	entries, _ := obj["policies"].([]any)
	for _, e := range entries {
		m, ok := e.(map[string]any)
		if !ok {
			continue // UnmarshalStrict reports the type error.
		}
		for k := range m {
			if k != "atespace" && k != "allowedNamespaces" && k != "secretSelector" {
				return fmt.Errorf("unknown field %q", k)
			}
		}
		if sel, ok := m["secretSelector"].(map[string]any); ok {
			for k := range sel {
				if k != "matchLabels" {
					return fmt.Errorf("unknown field %q", "secretSelector."+k)
				}
			}
		}
	}
	return nil
}
