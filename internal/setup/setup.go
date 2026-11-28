// Package setup implements the idempotent `multica-ax setup` provisioning
// flow and its `--check` dry run: placeholder credential Secrets, the
// credential provider's namespace policy grant, an AX connectivity probe,
// and runtime registration. It never logs or persists secret values.
package setup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// AX is the read-only AX surface used for the connectivity probe.
type AX interface {
	ListTasks(ctx context.Context, atespace string, pageSize int32, pageToken string) (*v1alpha1.ListTasksResponse, error)
}

// Deps are setup's collaborators; all are required.
type Deps struct {
	AX          AX
	Credentials kube.Credentials
	Policy      kube.NamespacePolicy
	// Deployments restarts the credential provider after a policy grant.
	Deployments kube.DeploymentRestarter
	Multica     multicaclient.API
	Logger      *slog.Logger
}

// SecretAction is what setup found or did for one credential Secret key.
type SecretAction string

// Secret actions; SecretCreated is the only write.
const (
	SecretVerified SecretAction = "verified"
	SecretCreated  SecretAction = "created"
	SecretMissing  SecretAction = "missing"
	// SecretPlaceholder is a key still holding an earlier run's placeholder.
	SecretPlaceholder SecretAction = "placeholder"
)

// SecretStatus is the state of one credential Secret key.
type SecretStatus struct {
	Namespace   string
	Name        string
	Key         string
	Placeholder bool
	Action      SecretAction
}

// PolicyAction is the state of the credential provider's namespace grant.
type PolicyAction string

// Policy actions.
const (
	PolicyGranted        PolicyAction = "granted"
	PolicyGrantedBySetup PolicyAction = "granted-by-setup"
	PolicyMissing        PolicyAction = "missing"
)

// Report is the printable result of Provision, populated even on error.
type Report struct {
	Secrets          []SecretStatus
	NamespacePolicy  PolicyAction
	WorkspaceOK      bool
	AXOK             bool
	Runtimes         []multicaclient.RegisteredRuntime
	AgentUpdateLines []string
	Warnings         []string
}

// credentialRef is a Secret key setup checks; required ones get a
// placeholder when absent.
type credentialRef struct {
	egress.SecretRef
	required bool
}

// Provision checks the configured credential inputs and, unless dryRun,
// creates missing placeholders, grants the namespace policy and registers the
// runtimes. A dry run performs no writes. Every hard failure in the sweep is
// returned as one joined error.
func Provision(ctx context.Context, deps Deps, cfg config.Config, dryRun bool) (Report, error) {
	var report Report
	logger := deps.Logger

	var hard []error
	addErr := func(format string, args ...any) {
		hard = append(hard, fmt.Errorf(format, args...))
	}
	addWarning := func(format string, args ...any) {
		report.Warnings = append(report.Warnings, fmt.Sprintf(format, args...))
	}

	if _, err := deps.AX.ListTasks(ctx, cfg.AX.Atespace, 1, ""); err != nil {
		addErr("ax ListTasks in atespace %q: %v", cfg.AX.Atespace, err)
	} else {
		report.AXOK = true
	}

	for _, ref := range credentialRefs(cfg) {
		status, err := provisionSecret(ctx, deps.Credentials, ref, dryRun)
		if err != nil {
			addErr("secret %s/%s key %q: %w", ref.Namespace, ref.Secret, ref.Key, err)
		}
		report.Secrets = append(report.Secrets, status)
		switch {
		case status.Action == SecretCreated:
			addWarning("created placeholder secret %s/%s key %q; rotate it before the first run", ref.Namespace, ref.Secret, ref.Key)
			logger.Info("placeholder secret created", "namespace", ref.Namespace, "secret", ref.Secret, "key", ref.Key)
		case status.Placeholder:
			addWarning("secret %s/%s key %q still holds the setup placeholder; rotate it before the first run", ref.Namespace, ref.Secret, ref.Key)
		}
	}

	namespaces, allowedErr := deps.Policy.Allowed(ctx, cfg.AX.Atespace)
	granted := allowedErr == nil && slices.Contains(namespaces, cfg.Credentials.Namespace)
	switch {
	case granted:
		report.NamespacePolicy = PolicyGranted
	case dryRun && allowedErr != nil:
		report.NamespacePolicy = PolicyMissing
		addErr("namespace policy for atespace %q: %v", cfg.AX.Atespace, allowedErr)
	case dryRun:
		report.NamespacePolicy = PolicyMissing
		addErr("namespace policy does not allow atespace %q to read namespace %q", cfg.AX.Atespace, cfg.Credentials.Namespace)
	default:
		if err := deps.Policy.EnsureAllowed(ctx, cfg.AX.Atespace, cfg.Credentials.Namespace); err != nil {
			report.NamespacePolicy = PolicyMissing
			addErr("grant namespace policy for atespace %q: %v", cfg.AX.Atespace, err)
			break
		}
		report.NamespacePolicy = PolicyGrantedBySetup
		reloadCredentialProvider(ctx, cfg, deps, addWarning, logger)
		logger.Info("namespace policy granted", "atespace", cfg.AX.Atespace, "namespace", cfg.Credentials.Namespace)
	}

	switch {
	case dryRun:
		if err := deps.Multica.WorkspaceReadable(ctx); err != nil {
			addErr("multica workspace is not readable: %v", err)
		} else {
			report.WorkspaceOK = true
		}
	case len(hard) > 0:
		addWarning("runtime registration skipped because setup checks failed")
	default:
		registered, err := deps.Multica.Register(ctx, cfg.Hosts())
		if err != nil {
			addErr("register runtime: %v", err)
			break
		}
		runtimes := registered.Runtimes()
		report.Runtimes = runtimes
		report.WorkspaceOK = true
		report.AgentUpdateLines = agentUpdateLines(runtimes)
		for _, rt := range runtimes {
			logger.Info("runtime registered", "runtime_id", rt.ID, "provider", rt.Provider, "profile", rt.Profile, "harness", rt.Harness)
		}
	}

	return report, errors.Join(hard...)
}

// credentialRefs returns the deduplicated, sorted Secret keys the config's
// profiles and agent bindings inject. Git credentials are optional (public
// repositories clone anonymously); model endpoint, agent and MCP credentials
// are required, also when a git host shares their Secret. Extra rules name
// operator-managed Secrets, and the runtime writes task tokens.
func credentialRefs(cfg config.Config) []credentialRef {
	index := map[egress.SecretRef]int{}
	var refs []credentialRef
	add := func(s config.CredentialSecret) {
		if s.Kind == config.CredentialExtraRule {
			return
		}
		i, ok := index[s.Secret]
		if !ok {
			i = len(refs)
			index[s.Secret] = i
			refs = append(refs, credentialRef{SecretRef: s.Secret})
		}
		refs[i].required = refs[i].required || !s.Optional
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.Profiles)) {
		for _, s := range cfg.ProfileSecrets(name) {
			add(s)
		}
	}
	for _, agentID := range slices.Sorted(maps.Keys(cfg.Bindings)) {
		for _, s := range config.BindingSecrets(cfg.Credentials.Namespace, agentID, cfg.Bindings[agentID]) {
			add(s)
		}
	}
	slices.SortFunc(refs, func(a, b credentialRef) int {
		return cmp.Or(
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Secret, b.Secret),
			cmp.Compare(a.Key, b.Key),
		)
	})
	return refs
}

// reloadCredentialProvider restarts the credential provider Deployment, which
// reads the namespace policy only at startup. RBAC may deny the restart, in
// which case the warning asks the operator to do it.
func reloadCredentialProvider(ctx context.Context, cfg config.Config, deps Deps, addWarning func(string, ...any), logger *slog.Logger) {
	ns, name := cfg.Credentials.ProviderNamespace, cfg.Credentials.ProviderDeployment
	if err := deps.Deployments.RestartDeployment(ctx, ns, name); err != nil {
		addWarning("credential-provider restart failed (%v); restart deployment %s/%s manually", err, ns, name)
		return
	}
	logger.Info("credential provider restarted", "namespace", ns, "deployment", name)
}

// provisionSecret reports one Secret key and, for a required key outside a
// dry run, writes a placeholder if it is absent. Existing values are never
// overwritten, including one written concurrently after the initial read.
func provisionSecret(ctx context.Context, creds kube.Credentials, ref credentialRef, dryRun bool) (SecretStatus, error) {
	status := SecretStatus{Namespace: ref.Namespace, Name: ref.Secret, Key: ref.Key, Action: SecretMissing}
	present := func(value string, placeholderAction SecretAction) (SecretStatus, error) {
		status.Placeholder = value == kube.PlaceholderSecretValue
		status.Action = SecretVerified
		if status.Placeholder {
			status.Action = placeholderAction
		}
		return status, nil
	}

	value, err := creds.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key)
	switch {
	case err == nil:
		return present(value, SecretPlaceholder)
	case !errors.Is(err, kube.ErrNotFound) && !errors.Is(err, kube.ErrSecretKeyMissing):
		return status, err
	case !ref.required:
		return status, nil
	case dryRun:
		return status, kube.ErrNotFound
	}

	existing, found, err := creds.EnsureSecretIfKeyAbsent(ctx, ref.Namespace, ref.Secret, ref.Key, kube.PlaceholderSecretValue)
	switch {
	case err != nil:
		return status, err
	case found:
		return present(existing, SecretCreated)
	default:
		return present(kube.PlaceholderSecretValue, SecretCreated)
	}
}

// agentUpdateLines tells the operator how to bind agents to each runtime.
func agentUpdateLines(runtimes []multicaclient.RegisteredRuntime) []string {
	lines := []string{"bind agents in Multica to the runtime of their profile and harness:"}
	for _, rt := range runtimes {
		lines = append(lines, fmt.Sprintf("  profile %s, %s: multica agent update <agent-id> --runtime-id %s", rt.Profile, config.HarnessLabel(rt.Harness), rt.ID))
	}
	return lines
}
