// Package setup implements the idempotent `multica-ax setup` provisioning
// flow and its `--check` dry run: placeholder credential Secrets, the
// credential provider's namespace policy grant, an AX connectivity probe, and
// runtime registration. It never logs or persists secret values.
package setup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// AX is the read-only AX surface used for the connectivity probe.
type AX interface {
	ListTasks(ctx context.Context, atespace string, pageSize int32, pageToken string) (*v1alpha1.ListTasksResponse, error)
}

// Multica is the Multica surface setup needs.
type Multica interface {
	Register(ctx context.Context, req multicaclient.RegisterRequest) (runtimeID string, err error)
	WorkspaceReadable(ctx context.Context) error
}

// Deps are setup's collaborators. Deployments and Logger are optional.
type Deps struct {
	AX          AX
	Credentials kube.Credentials
	Policy      kube.NamespacePolicy
	// Deployments restarts the credential provider after a policy grant; when
	// nil the operator is told to restart it manually.
	Deployments kube.DeploymentRestarter
	Multica     Multica
	Logger      *slog.Logger
}

// SecretStatus is the state of one credential Secret key.
type SecretStatus struct {
	Namespace   string
	Name        string
	Key         string
	Present     bool
	Placeholder bool
	// Action is "verified", "created", "missing", or "placeholder".
	Action string
}

// NamespacePolicyStatus reports the credential provider's namespace grant.
type NamespacePolicyStatus struct {
	Granted bool
	// Action is "granted", "granted-by-setup", or "missing".
	Action string
}

// Report is the printable result of Provision, populated even on error.
type Report struct {
	Secrets          []SecretStatus
	NamespacePolicy  NamespacePolicyStatus
	WorkspaceOK      bool
	AXOK             bool
	RuntimeID        string
	AgentUpdateLines []string
	Warnings         []string
}

// credentialRef is a Secret key setup checks; required ones get a
// placeholder when absent.
type credentialRef struct {
	kube.CredentialRef
	required bool
}

// Provision checks the configured credential inputs and, unless dryRun,
// creates missing placeholders, grants the namespace policy and registers the
// runtime. A dry run performs no writes. Every hard failure in the sweep is
// returned as one joined error.
func Provision(ctx context.Context, deps Deps, cfg config.Config, dryRun bool) (Report, error) {
	var report Report
	switch {
	case deps.AX == nil:
		return report, errors.New("setup: ax client is required")
	case deps.Credentials == nil:
		return report, errors.New("setup: credentials are required")
	case deps.Policy == nil:
		return report, errors.New("setup: namespace policy is required")
	case deps.Multica == nil:
		return report, errors.New("setup: multica client is required")
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	var hard []error
	addErr := func(format string, args ...any) {
		hard = append(hard, fmt.Errorf(format, args...))
	}
	addWarning := func(format string, args ...any) {
		report.Warnings = append(report.Warnings, fmt.Sprintf(format, args...))
	}

	if cfg.AgentServerPassword == "" {
		addErr("MULTICA_AGENT_SERVER_PASSWORD must be set: the agent server would run without authentication")
	}

	if _, err := deps.AX.ListTasks(ctx, cfg.AX.Atespace, 1, ""); err != nil {
		addErr("ax ListTasks in atespace %q: %v", cfg.AX.Atespace, err)
	} else {
		report.AXOK = true
	}

	refs, err := credentialRefs(cfg)
	if err != nil {
		hard = append(hard, err)
	}
	for _, ref := range refs {
		status, err := provisionSecret(ctx, deps.Credentials, ref, dryRun)
		if err != nil {
			addErr("secret %s/%s key %q: %w", ref.Namespace, ref.Secret, ref.Key, err)
		}
		report.Secrets = append(report.Secrets, status)
		switch {
		case status.Action == "created":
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
		report.NamespacePolicy = NamespacePolicyStatus{Granted: true, Action: "granted"}
	case dryRun && allowedErr != nil:
		report.NamespacePolicy.Action = "missing"
		addErr("namespace policy for atespace %q: %v", cfg.AX.Atespace, allowedErr)
	case dryRun:
		report.NamespacePolicy.Action = "missing"
		addErr("namespace policy does not allow atespace %q to read namespace %q", cfg.AX.Atespace, cfg.Credentials.Namespace)
	default:
		if err := deps.Policy.EnsureAllowed(ctx, cfg.AX.Atespace, cfg.Credentials.Namespace); err != nil {
			report.NamespacePolicy.Action = "missing"
			addErr("grant namespace policy for atespace %q: %v", cfg.AX.Atespace, err)
			break
		}
		report.NamespacePolicy = NamespacePolicyStatus{Granted: true, Action: "granted-by-setup"}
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
		runtimeID, err := deps.Multica.Register(ctx, multicaclient.RegisterRequest{
			WorkspaceID: cfg.Multica.WorkspaceID,
			DeviceName:  cfg.Multica.BridgeName,
		})
		if err != nil {
			addErr("register runtime: %v", err)
			break
		}
		report.RuntimeID = runtimeID
		report.WorkspaceOK = true
		report.AgentUpdateLines = agentUpdateLines(cfg.Bindings, runtimeID)
		logger.Info("runtime registered", "runtime_id", runtimeID)
	}

	return report, errors.Join(hard...)
}

// credentialRefs returns the deduplicated, sorted Secret keys the config's
// egress rules reference. Git credentials are optional (public repositories
// clone anonymously); model, agent and MCP credentials are required. Task
// tokens are created by the runtime, not setup.
func credentialRefs(cfg config.Config) ([]credentialRef, error) {
	ns := cfg.Credentials.Namespace
	seen := map[kube.CredentialRef]bool{}
	var refs []credentialRef
	add := func(ref kube.CredentialRef, required bool) {
		if !seen[ref] {
			seen[ref] = true
			refs = append(refs, credentialRef{CredentialRef: ref, required: required})
		}
	}

	var errs []error
	for _, name := range slices.Sorted(maps.Keys(cfg.Profiles)) {
		p := cfg.Profiles[name]
		for _, host := range p.GitHosts {
			if host != "" {
				auth := p.GitAuth[host]
				add(kube.GitCredentialRef(ns, name, host).Override(auth.SecretName, auth.SecretKey), false)
			}
		}
		switch {
		case p.ModelProvider == "":
		case p.ModelHost() == "":
			errs = append(errs, fmt.Errorf("profile %q: model provider %q has no known host; cannot build the model egress rule", name, p.ModelProvider))
		default:
			add(kube.ModelCredentialRef(ns, name), true)
		}
	}
	for _, agentID := range slices.Sorted(maps.Keys(cfg.Bindings)) {
		for _, cred := range cfg.Bindings[agentID].Credentials {
			add(kube.AgentCredentialRef(ns, agentID, config.NormalizeHost(cred.Host)).Override(cred.SecretName, cred.SecretKey), true)
		}
	}
	// Credentials may name an operator-managed Secret.
	for _, name := range slices.Sorted(maps.Keys(cfg.Profiles)) {
		for host, cred := range cfg.Profiles[name].MCPAuth {
			add(kube.MCPCredentialRef(ns, name, host).Override(cred.SecretName, cred.SecretKey), true)
		}
	}

	slices.SortFunc(refs, func(a, b credentialRef) int {
		return cmp.Or(
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Secret, b.Secret),
			cmp.Compare(a.Key, b.Key),
		)
	})
	return refs, errors.Join(errs...)
}

// reloadCredentialProvider restarts the credential provider Deployment, which
// reads the namespace policy only at startup. RBAC may deny the restart, in
// which case the warning asks the operator to do it.
func reloadCredentialProvider(ctx context.Context, cfg config.Config, deps Deps, addWarning func(string, ...any), logger *slog.Logger) {
	ns, name := cfg.Credentials.ProviderNamespace, cfg.Credentials.ProviderDeployment
	if deps.Deployments == nil || name == "" {
		addWarning("the credential provider loads the namespace policy once at startup; restart deployment %s/%s after this change", ns, name)
		return
	}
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
	status := SecretStatus{Namespace: ref.Namespace, Name: ref.Secret, Key: ref.Key, Action: "missing"}
	present := func(value, placeholderAction string) (SecretStatus, error) {
		status.Present = true
		status.Placeholder = value == kube.PlaceholderSecretValue
		status.Action = "verified"
		if status.Placeholder {
			status.Action = placeholderAction
		}
		return status, nil
	}

	value, err := creds.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key)
	switch {
	case err == nil:
		return present(value, "placeholder")
	case !errors.Is(err, kube.ErrNotFound) && !errors.Is(err, kube.ErrSecretKeyMissing):
		return status, err
	case !ref.required:
		return status, nil
	case dryRun:
		return status, fmt.Errorf("secret %s/%s key %q: %w", ref.Namespace, ref.Secret, ref.Key, kube.ErrNotFound)
	}

	existing, found, err := creds.EnsureSecretIfKeyAbsent(ctx, ref.Namespace, ref.Secret, ref.Key, kube.PlaceholderSecretValue)
	switch {
	case err != nil:
		return status, err
	case found:
		return present(existing, "created")
	default:
		return present(kube.PlaceholderSecretValue, "created")
	}
}

// agentUpdateLines renders the command tying each bound agent to the runtime,
// or a single template line when there are no bindings.
func agentUpdateLines(bindings map[string]config.Binding, runtimeID string) []string {
	if len(bindings) == 0 {
		return []string{"multica agent update <agent-id> --runtime-id " + runtimeID}
	}
	var lines []string
	for _, agentID := range slices.Sorted(maps.Keys(bindings)) {
		lines = append(lines, fmt.Sprintf("multica agent update %s --runtime-id %s", agentID, runtimeID))
	}
	return lines
}
