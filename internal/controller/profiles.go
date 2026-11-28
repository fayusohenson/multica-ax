package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

const (
	profileBridgeIndex   = "spec.bridgeRef.name"
	profileEndpointIndex = "spec.modelEndpoints.name"
)

// IndexFields registers the field indexes the controllers list profiles by.
func IndexFields(ctx context.Context, indexer client.FieldIndexer) error {
	for field, fn := range indexers {
		if err := indexer.IndexField(ctx, &multicavaxv1alpha1.MulticaAXProfile{}, field, fn); err != nil {
			return fmt.Errorf("index MulticaAXProfile %s: %w", field, err)
		}
	}
	return nil
}

var indexers = map[string]client.IndexerFunc{
	profileBridgeIndex: func(obj client.Object) []string {
		return []string{obj.(*multicavaxv1alpha1.MulticaAXProfile).Spec.BridgeRef.Name}
	},
	profileEndpointIndex: func(obj client.Object) []string {
		p := obj.(*multicavaxv1alpha1.MulticaAXProfile)
		names := make([]string, 0, len(p.Spec.ModelEndpoints))
		for _, ref := range p.Spec.ModelEndpoints {
			names = append(names, ref.Name)
		}
		return names
	},
}

func listProfiles(ctx context.Context, c client.Reader, namespace, field, value string) ([]multicavaxv1alpha1.MulticaAXProfile, error) {
	var list multicavaxv1alpha1.MulticaAXProfileList
	if err := c.List(ctx, &list, client.InNamespace(namespace), client.MatchingFields{field: value}); err != nil {
		return nil, fmt.Errorf("list MulticaAXProfiles by %s: %w", field, err)
	}
	slices.SortFunc(list.Items, func(a, b multicavaxv1alpha1.MulticaAXProfile) int { return strings.Compare(a.Name, b.Name) })
	return list.Items, nil
}

// profileEndpoints skips endpoints that do not exist.
func profileEndpoints(ctx context.Context, c client.Reader, p *multicavaxv1alpha1.MulticaAXProfile) (map[string]*multicavaxv1alpha1.MulticaAXModelEndpoint, error) {
	out := map[string]*multicavaxv1alpha1.MulticaAXModelEndpoint{}
	for _, ref := range p.Spec.ModelEndpoints {
		var e multicavaxv1alpha1.MulticaAXModelEndpoint
		err := c.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: ref.Name}, &e)
		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return nil, fmt.Errorf("get MulticaAXModelEndpoint %q: %w", ref.Name, err)
		}
		out[ref.Name] = &e
	}
	return out, nil
}

// acceptProfile returns a rejection as a *conditionError.
func acceptProfile(ctx context.Context, c, secrets client.Reader, p *multicavaxv1alpha1.MulticaAXProfile, credNS string) (map[string]*multicavaxv1alpha1.MulticaAXModelEndpoint, config.Config, error) {
	endpoints, err := profileEndpoints(ctx, c, p)
	if err != nil {
		return nil, config.Config{}, err
	}
	cfg, err := validateProfile(p, endpoints, credNS)
	if err != nil {
		if isConditionError(err) {
			return nil, config.Config{}, err
		}
		return nil, config.Config{}, &conditionError{Reason: multicavaxv1alpha1.ReasonInvalidSpec, Message: err.Error()}
	}
	if err := secretsAllowed(ctx, secrets, credNS, p.Namespace, profileSecrets(cfg, p.Name)); err != nil {
		return nil, config.Config{}, err
	}
	return endpoints, cfg, nil
}

// credentialSecret's Optional marks a default git Secret, which may be
// missing.
type credentialSecret struct {
	Field    string
	Name     string
	Host     string
	Optional bool
}

// profileSecrets lists credential Secrets as the worker resolves them. Unlike
// the worker, which falls back to a pass-through rule, the operator rejects a
// profile whose git Secret is not opened to the bridge; only a missing
// default-named one is tolerated.
func profileSecrets(cfg config.Config, profile string) []credentialSecret {
	p := cfg.Profiles[profile]
	var out []credentialSecret
	for _, s := range cfg.ProfileSecrets(profile) {
		var field string
		switch s.Kind {
		case config.CredentialEndpoint:
			field = fmt.Sprintf("MulticaAXModelEndpoint %s spec.auth", s.Source)
		case config.CredentialGit:
			field = fmt.Sprintf("spec.gitCredentials[%s]", s.Source)
		case config.CredentialMCP:
			field = fmt.Sprintf("spec.mcpCredentials[%s]", s.Source)
		case config.CredentialExtraRule:
			field = fmt.Sprintf("spec.extraGatewayRules[%d].https.effects.replaceHeaders[%d].credentialUri", s.RuleIndex, s.HeaderIndex)
		}
		for _, host := range s.Hosts {
			out = append(out, credentialSecret{
				Field:    field,
				Name:     s.Secret.Secret,
				Host:     host,
				Optional: s.Kind == config.CredentialGit && p.GitAuth[s.Source].SecretName == "",
			})
		}
	}
	return out
}

func credentialsSecrets(cr *multicavaxv1alpha1.MulticaAXAgentCredentials, agentID, credNS string) []credentialSecret {
	var out []credentialSecret
	for _, s := range config.BindingSecrets(credNS, agentID, configBindingFromCR(cr)) {
		out = append(out, credentialSecret{
			Field: fmt.Sprintf("agent credentials %s spec.credentials[%s]", cr.Name, s.Source),
			Name:  s.Secret.Secret,
			Host:  s.Source,
		})
	}
	return out
}

// secretsAllowed checks that every Secret in a shared credNS exists and its
// annotations allow bridgeNS and its host.
func secretsAllowed(ctx context.Context, c client.Reader, credNS, bridgeNS string, refs []credentialSecret) error {
	if credNS == bridgeNS {
		return nil
	}
	for _, ref := range refs {
		secret := &metav1.PartialObjectMetadata{}
		secret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
		err := c.Get(ctx, client.ObjectKey{Namespace: credNS, Name: ref.Name}, secret)
		switch {
		case apierrors.IsNotFound(err) && ref.Optional:
			continue
		case apierrors.IsNotFound(err):
			return conditionErrorf(multicavaxv1alpha1.ReasonSecretUnavailable,
				"%s: Secret %q does not exist in the shared credential namespace %q; create it with the annotations %s: %s and %s: %s",
				ref.Field, ref.Name, credNS, kube.AllowedNamespacesAnnotation, bridgeNS, kube.AllowedHostsAnnotation, ref.Host)
		case err != nil:
			return fmt.Errorf("get Secret %s/%s: %w", credNS, ref.Name, err)
		}
		annotations := secret.GetAnnotations()
		if kube.SecretAllows(annotations, bridgeNS, ref.Host) {
			continue
		}
		kind, value, annotation := "host", ref.Host, kube.AllowedHostsAnnotation
		if !kube.SecretAllows(map[string]string{kube.AllowedNamespacesAnnotation: annotations[kube.AllowedNamespacesAnnotation], kube.AllowedHostsAnnotation: "*"}, bridgeNS, "") {
			kind, value, annotation = "namespace", bridgeNS, kube.AllowedNamespacesAnnotation
		}
		return conditionErrorf(multicavaxv1alpha1.ReasonSecretNotAllowed,
			"%s: Secret %q in the shared credential namespace %q does not allow %s %q; add it (or \"*\") to the Secret's %s annotation",
			ref.Field, ref.Name, credNS, kind, value, annotation)
	}
	return nil
}

func hasDefaultGitSecret(cfg config.Config, profile string) bool {
	for _, s := range cfg.ProfileSecrets(profile) {
		if s.Kind == config.CredentialGit && cfg.Profiles[profile].GitAuth[s.Source].SecretName == "" {
			return true
		}
	}
	return false
}

// gitCredentialsCondition reports the default-named git Secrets that exist;
// hosts without one clone anonymously by design. exists is false, and nothing
// is reported, when none do.
func gitCredentialsCondition(ctx context.Context, secrets client.Reader, cfg config.Config, profile string) (status metav1.ConditionStatus, reason, message string, exists bool, err error) {
	var unusable, anonymous []string
	n := 0
	for _, s := range cfg.ProfileSecrets(profile) {
		if s.Kind != config.CredentialGit || cfg.Profiles[profile].GitAuth[s.Source].SecretName != "" {
			continue
		}
		var secret corev1.Secret
		err := secrets.Get(ctx, client.ObjectKey{Namespace: s.Secret.Namespace, Name: s.Secret.Secret}, &secret)
		switch {
		case apierrors.IsNotFound(err):
			anonymous = append(anonymous, s.Source)
			continue
		case err != nil:
			return "", "", "", false, fmt.Errorf("get Secret %s/%s: %w", s.Secret.Namespace, s.Secret.Secret, err)
		}
		n++
		if value := secret.Data[s.Secret.Key]; len(value) == 0 || string(value) == kube.PlaceholderSecretValue {
			unusable = append(unusable, s.Secret.Secret)
		}
	}
	switch {
	case n == 0:
		return "", "", "", false, nil
	case len(unusable) > 0:
		return metav1.ConditionFalse, multicavaxv1alpha1.ReasonPlaceholder,
			fmt.Sprintf("Secret(s) %s are empty or still hold the placeholder; those hosts clone anonymously", strings.Join(unusable, ", ")), true, nil
	}
	msg := fmt.Sprintf("%d git credential(s) usable", n)
	if len(anonymous) > 0 {
		msg += fmt.Sprintf("; %s clone anonymously (no Secret)", strings.Join(anonymous, ", "))
	}
	return metav1.ConditionTrue, multicavaxv1alpha1.ReasonConfigured, msg, true, nil
}
