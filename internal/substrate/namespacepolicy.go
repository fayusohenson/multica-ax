package substrate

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

// The credential-provider namespace policy is a single ConfigMap consumed by
// the k8s.io credential provider at startup. The schema matches upstream's
// cmd/credential-provider/kubernetes-secrets/nsauthz.go.
const (
	namespacePolicyNamespace = "ate-system"
	namespacePolicyConfigMap = "k8s-credential-provider-namespace-policy"
	namespacePolicyKey       = "namespace-policy.yaml"
)

// NamespacePolicy manages the credential provider's atespace -> namespace
// allow-list. The provider resolves an egress rule's Secret only when the
// actor's atespace is allowed to read that namespace.
type NamespacePolicy interface {
	// Allowed returns the namespaces granted to atespace. A missing ConfigMap
	// reports ErrNotFound (errors.Is-compatible).
	Allowed(ctx context.Context, atespace string) ([]string, error)

	// EnsureAllowed read-modify-writes the policy ConfigMap, adding namespace
	// to atespace's allowedNamespaces while preserving every other entry. It
	// creates the ConfigMap when absent and refuses to overwrite an unparseable
	// existing document.
	EnsureAllowed(ctx context.Context, atespace, namespace string) error
}

type namespacePolicyDocument struct {
	Policies []namespacePolicyEntry `json:"policies"`
}

type namespacePolicyEntry struct {
	Atespace          string   `json:"atespace"`
	AllowedNamespaces []string `json:"allowedNamespaces"`
}

type k8sNamespacePolicy struct {
	clientset kubernetes.Interface
	namespace string
}

// NewK8sNamespacePolicy constructs a NamespacePolicy backed by a Kubernetes
// clientset (any kubernetes.Interface, including the fake clientset in tests).
// namespace is where Substrate's k8s.io credential provider reads its policy
// ConfigMap (Substrate's install default is "ate-system"); empty selects the
// default.
func NewK8sNamespacePolicy(clientset kubernetes.Interface, namespace string) NamespacePolicy {
	if strings.TrimSpace(namespace) == "" {
		namespace = namespacePolicyNamespace
	}
	return &k8sNamespacePolicy{clientset: clientset, namespace: namespace}
}

func (p *k8sNamespacePolicy) configMaps() typedcorev1.ConfigMapInterface {
	return p.clientset.CoreV1().ConfigMaps(p.namespace)
}

func (p *k8sNamespacePolicy) Allowed(ctx context.Context, atespace string) ([]string, error) {
	cm, err := p.configMaps().Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		return nil, fmt.Errorf("substrate: namespace policy: %w", ErrNotFound)
	case err != nil:
		return nil, fmt.Errorf("substrate: get namespace policy: %w", err)
	}
	doc, err := parseNamespacePolicy(cm.Data[namespacePolicyKey])
	if err != nil {
		return nil, err
	}
	for _, entry := range doc.Policies {
		if entry.Atespace == atespace {
			return append([]string(nil), entry.AllowedNamespaces...), nil
		}
	}
	return nil, nil
}

// EnsureAllowed read-modify-writes the policy ConfigMap, adding namespace to
// atespace's allowedNamespaces while preserving every other entry. It creates
// the ConfigMap when absent and refuses to overwrite an unparseable existing
// document. The ConfigMap is shared across all atespaces, so concurrent setup
// runs race on Update: like EnsureSecret, a lost race is retried against the
// fresh state, bounded.
func (p *k8sNamespacePolicy) EnsureAllowed(ctx context.Context, atespace, namespace string) error {
	for range ensureAttempts {
		done, err := p.ensureAllowedOnce(ctx, atespace, namespace)
		if err != nil || done {
			return err
		}
		if err := sleepCtx(ctx, conflictRetryDelay); err != nil {
			return fmt.Errorf("substrate: update namespace policy: %w", err)
		}
	}
	return fmt.Errorf("substrate: update namespace policy: conflict persists after %d attempts", ensureAttempts)
}

// ensureAllowedOnce performs one read-modify-write round. It returns done=false
// when the write must be retried (a lost race against a concurrent writer),
// and wraps every other error.
func (p *k8sNamespacePolicy) ensureAllowedOnce(ctx context.Context, atespace, namespace string) (bool, error) {
	cm, err := p.configMaps().Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		doc := namespacePolicyDocument{Policies: []namespacePolicyEntry{{
			Atespace:          atespace,
			AllowedNamespaces: []string{namespace},
		}}}
		data, err := yaml.Marshal(doc)
		if err != nil {
			return false, fmt.Errorf("substrate: marshal namespace policy: %w", err)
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
			return false, fmt.Errorf("substrate: create namespace policy: %w", err)
		}
		// Lost a create race: re-read the winner and fall through to the merge
		// path instead of failing the whole provision.
		cm, err = p.configMaps().Get(ctx, namespacePolicyConfigMap, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("substrate: get namespace policy: %w", err)
		}
	case err != nil:
		return false, fmt.Errorf("substrate: get namespace policy: %w", err)
	}

	doc, err := parseNamespacePolicy(cm.Data[namespacePolicyKey])
	if err != nil {
		return false, err
	}
	for i := range doc.Policies {
		if doc.Policies[i].Atespace != atespace {
			continue
		}
		if slices.Contains(doc.Policies[i].AllowedNamespaces, namespace) {
			return true, nil // already granted; no write
		}
		doc.Policies[i].AllowedNamespaces = append(doc.Policies[i].AllowedNamespaces, namespace)
		return p.update(ctx, cm, doc)
	}
	doc.Policies = append(doc.Policies, namespacePolicyEntry{
		Atespace:          atespace,
		AllowedNamespaces: []string{namespace},
	})
	return p.update(ctx, cm, doc)
}

func (p *k8sNamespacePolicy) update(ctx context.Context, cm *corev1.ConfigMap, doc namespacePolicyDocument) (bool, error) {
	data, err := yaml.Marshal(doc)
	if err != nil {
		return false, fmt.Errorf("substrate: marshal namespace policy: %w", err)
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[namespacePolicyKey] = string(data)
	if _, err := p.configMaps().Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		if k8serrors.IsConflict(err) {
			// A concurrent setup run rewrote the shared ConfigMap between our
			// Get and Update: re-read and re-merge.
			return false, nil
		}
		return false, fmt.Errorf("substrate: update namespace policy: %w", err)
	}
	return true, nil
}

// parseNamespacePolicy decodes the policy document. An absent/blank document is
// an empty policy; anything unparseable is a hard error so a broken document is
// never silently overwritten. Decoding is strict: a doc with misnamed keys
// would otherwise decode to an empty document, and writing that back would
// delete every other atespace's grants.
func parseNamespacePolicy(doc string) (namespacePolicyDocument, error) {
	var out namespacePolicyDocument
	if strings.TrimSpace(doc) == "" {
		return out, nil
	}
	if err := checkNamespacePolicyKeys(doc); err != nil {
		return namespacePolicyDocument{}, fmt.Errorf("substrate: unparseable namespace policy: %w", err)
	}
	if err := yaml.UnmarshalStrict([]byte(doc), &out); err != nil {
		return namespacePolicyDocument{}, fmt.Errorf("substrate: unparseable namespace policy: %w", err)
	}
	return out, nil
}

// checkNamespacePolicyKeys rejects misnamed keys exactly. UnmarshalStrict
// rejects unknown fields, but sigs.k8s.io/yaml decodes through encoding/json,
// whose field matching is case-insensitive: "allowednamespaces" would
// otherwise be accepted as "allowedNamespaces" and the real namespaces
// silently dropped on write-back.
func checkNamespacePolicyKeys(doc string) error {
	var raw any
	if err := yaml.Unmarshal([]byte(doc), &raw); err != nil {
		return err
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil // Not an object root: UnmarshalStrict reports the type error.
	}
	for k := range obj {
		if k != "policies" {
			return fmt.Errorf("unknown field %q", k)
		}
	}
	entries, ok := obj["policies"].([]any)
	if !ok {
		return nil
	}
	for _, e := range entries {
		m, ok := e.(map[string]any)
		if !ok {
			continue // UnmarshalStrict reports the type error.
		}
		for k := range m {
			if k != "atespace" && k != "allowedNamespaces" {
				return fmt.Errorf("unknown field %q", k)
			}
		}
	}
	return nil
}
