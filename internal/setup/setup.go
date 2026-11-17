// Package setup implements the idempotent `multica-substrate setup` and
// `--check` provisioning flow: actor templates, placeholder credential
// Secrets, the credential-provider namespace policy grant, and runtime
// registration. It never opens the journal and never persists or logs secret
// values.
package setup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Substrate is the read/write template surface setup needs.
type Substrate interface {
	EnsureAtespace(ctx context.Context, atespace string) error
	EnsureTemplate(ctx context.Context, spec substrate.TemplateSpec) error
	CheckTemplate(ctx context.Context, spec substrate.TemplateSpec) error
}

// Multica is the registration and read-only workspace surface setup needs.
type Multica interface {
	Register(ctx context.Context, req multicaclient.RegisterRequest) (runtimeID string, err error)
	WorkspaceReadable(ctx context.Context) error
}

// Deps is the set of collaborators setup needs. Getenv and Logger are optional.
type Deps struct {
	Substrate   Substrate
	Credentials substrate.Credentials
	Policy      substrate.NamespacePolicy
	// Deployments restarts one Deployment (best-effort; nil skips the
	// restart and the operator rolls the provider manually).
	Deployments substrate.DeploymentRestarter
	Multica     Multica
	Getenv      func(string) string
	Logger      *slog.Logger
}

// TemplateStatus is one profile's ActorTemplate state.
type TemplateStatus struct {
	Name    string
	Profile string
	// Action is one of "verified", "created", "missing", or "drift".
	Action string
}

// SecretStatus is one credential Secret reference's state.
type SecretStatus struct {
	Namespace   string
	Name        string
	Key         string
	Present     bool
	Placeholder bool
	// Action is one of "verified", "created", "missing", or "placeholder".
	Action string
}

// NamespacePolicyStatus reports the credential provider's namespace grant.
type NamespacePolicyStatus struct {
	Granted bool
	// Action is "granted", "granted-by-setup", or "missing".
	Action string
}

// Report is the human-printable result. It is populated even when
// Provision returns an error.
type Report struct {
	Templates        []TemplateStatus
	Secrets          []SecretStatus
	NamespacePolicy  NamespacePolicyStatus
	WorkspaceOK      bool
	AteapiOK         bool
	RuntimeID        string
	AgentUpdateLines []string
	Warnings         []string
}

var digestPinned = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-fA-F]{64}$`)

// templateDriftWarning is emitted whenever a template write hits drift, in both
// the dry-run check path and the ensure write path.
const templateDriftWarning = "actor template %q is immutable; rename it to apply the changed image or env"

// Provision ensures the configured actor templates and credential inputs and,
// when dryRun is false, registers the runtime. Dry-run performs zero writes and
// never registers or claims.
//
// Every hard failure is collected across the full sweep and returned as a
// joined error; the report is always populated. Secret values, the Multica PAT,
// and the actor password are never persisted or logged.
func Provision(ctx context.Context, deps Deps, cfg config.Config, dryRun bool) (Report, error) {
	var report Report

	switch {
	case deps.Substrate == nil:
		return report, errors.New("setup: substrate client is required")
	case deps.Credentials == nil:
		return report, errors.New("setup: credentials are required")
	case deps.Policy == nil:
		return report, errors.New("setup: namespace policy is required")
	case deps.Multica == nil:
		return report, errors.New("setup: multica client is required")
	}
	getenv := deps.Getenv
	if getenv == nil {
		getenv = os.Getenv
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

	// Validate every client input up front and collect the failures instead of
	// returning early, so one run reports template, secret, policy and workspace
	// state together.
	image := strings.TrimSpace(cfg.Substrate.ActorImage)
	imageOK := digestPinned.MatchString(image)
	if !imageOK {
		addErr("substrate.actor_image %q must be pinned by a sha256 digest (repo@sha256:<64 hex chars>)", cfg.Substrate.ActorImage)
	}
	if cfg.Substrate.ActorMemoryMB <= 0 {
		addErr("substrate.actor_memory_mb must be > 0, got %d", cfg.Substrate.ActorMemoryMB)
	}
	if cfg.Substrate.ActorCPUMillis <= 0 || cfg.Substrate.ActorCPUMillis > substrate.MaxCPUMillis {
		addErr("substrate.actor_cpu_millis must be in (0, %d], got %d", substrate.MaxCPUMillis, cfg.Substrate.ActorCPUMillis)
	}
	switch strings.ToUpper(strings.TrimSpace(cfg.Substrate.SnapshotFidelity)) {
	case "", "MEMORY", "VOLUMES", "ROOTFS":
	default:
		addErr("substrate.snapshot_fidelity %q must be MEMORY, VOLUMES, or ROOTFS", cfg.Substrate.SnapshotFidelity)
	}

	profileNames := make([]string, 0, len(cfg.Profiles))
	for name := range cfg.Profiles {
		profileNames = append(profileNames, name)
	}
	slices.Sort(profileNames)

	// The atespace must exist before any atespaced resource.
	if !dryRun {
		if err := deps.Substrate.EnsureAtespace(ctx, cfg.Substrate.Atespace); err != nil {
			addErr("ensure atespace %q: %v", cfg.Substrate.Atespace, err)
		}
	}

	password := getenv("OPENCODE_SERVER_PASSWORD")
	// The actor agent server authenticates with Basic auth against this
	// template-level password: without it the server would run unauthenticated.
	if password == "" {
		addErr("OPENCODE_SERVER_PASSWORD must be set: the actor agent server would run without authentication")
	}
	// The template env (and therefore the versioned template name) hashes the
	// resolved password, so a rotation selects a fresh template.
	cfg.OpenCodeServerPassword = password

	// One TemplateSpec per distinct ActorTemplate; shared templates are
	// ensured once and reported once per profile. The spec name carries the
	// version suffix (a hash of every template input), so a config change
	// selects a fresh immutable template instead of drifting into a dead end.
	var templateNames []string
	var templateRows []TemplateStatus
	specs := map[string]substrate.TemplateSpec{}
	for _, profileName := range profileNames {
		templateName := strings.TrimSpace(cfg.Profiles[profileName].ActorTemplate)
		if templateName == "" {
			addErr("profile %q has no actor_template", profileName)
			continue
		}
		if _, ok := specs[templateName]; !ok {
			spec, specWarnings, err := substrate.ActorTemplateSpec(cfg, templateName)
			if err != nil {
				addErr("profile %q: %v", profileName, err)
				continue
			}
			for _, warning := range specWarnings {
				addWarning("%s", warning)
			}
			specs[templateName] = spec
			templateNames = append(templateNames, templateName)
		}
		templateRows = append(templateRows, TemplateStatus{Name: specs[templateName].Name, Profile: profileName})
	}

	templateActions := map[string]string{}
	if imageOK {
		for _, templateName := range templateNames {
			spec := specs[templateName]
			action := provisionTemplate(ctx, deps.Substrate, spec, dryRun, &report, addErr, addWarning, logger)
			templateActions[spec.Name] = action
		}
	} else {
		// The image is a precondition for every template operation, but the rest
		// of the sweep still runs so one report shows all failures.
		for _, templateName := range templateNames {
			templateActions[specs[templateName].Name] = "missing"
			addWarning("actor template %q was not checked because substrate.actor_image is invalid", templateName)
		}
	}
	// The action map is fully populated before any row is emitted, so each row
	// just reads its template's action.
	for i := range templateRows {
		templateRows[i].Action = templateActions[templateRows[i].Name]
	}
	report.Templates = templateRows

	// Deterministic credential refs cover every git host and known model
	// provider. Git credentials are optional (public repositories clone
	// anonymously), so they are only reported, never provisioned; model and
	// agent credentials are required and get a setup placeholder. The
	// per-actor Multica task-token Secret is created by the runtime at run
	// start, not by setup.
	type refEntry struct {
		ref      substrate.CredentialRef
		required bool
	}
	refs := map[secretID]refEntry{}
	addRef := func(ref substrate.CredentialRef, required bool) {
		id := secretID{namespace: ref.Namespace, name: ref.Secret, key: ref.Key}
		if _, ok := refs[id]; !ok {
			refs[id] = refEntry{ref: ref, required: required}
		}
	}
	for _, profileName := range profileNames {
		p := cfg.Profiles[profileName]
		for _, host := range p.GitHosts {
			if strings.TrimSpace(host) == "" {
				continue
			}
			addRef(substrate.GitCredentialRef(cfg.Substrate.CredentialNamespace, profileName, host), false)
		}
		if p.ModelProvider == "" {
			continue
		}
		if substrate.ModelHost(p) == "" {
			addErr("profile %q: model provider %q has no known host; cannot build the model egress rule", profileName, p.ModelProvider)
			continue
		}
		addRef(substrate.ModelCredentialRef(cfg.Substrate.CredentialNamespace, profileName), true)
	}
	// Per-agent egress credentials are declared in the bindings; the operator
	// opted in, so the placeholder follows the required rules.
	for _, agentID := range slices.Sorted(maps.Keys(cfg.Bindings)) {
		for _, cred := range cfg.Bindings[agentID].Credentials {
			addRef(substrate.AgentCredentialRef(cfg.Substrate.CredentialNamespace, agentID, strings.ToLower(strings.TrimSpace(cred.Host))), true)
		}
	}
	// Operator MCP credentials (profile mcp_auth) are required too: the
	// operator explicitly declared gateway-injected auth, and a missing
	// Secret would fail every MCP call to that host opaquely. The
	// deterministic ref matches what the runtime resolves; SecretName/
	// SecretKey overrides point at the operator's own Secret.
	for profileName := range cfg.Profiles {
		for host, cred := range cfg.Profiles[profileName].MCPAuth {
			ref := substrate.MCPCredentialRef(cfg.Substrate.CredentialNamespace, profileName, host)
			if cred.SecretName != "" {
				ref.Secret = substrate.SanitizeSecretName(cred.SecretName)
			}
			if cred.SecretKey != "" {
				ref.Key = cred.SecretKey
			}
			addRef(ref, true)
		}
	}

	ordered := make([]refEntry, 0, len(refs))
	for _, entry := range refs {
		ordered = append(ordered, entry)
	}
	slices.SortFunc(ordered, func(a, b refEntry) int {
		return cmp.Or(
			cmp.Compare(a.ref.Namespace, b.ref.Namespace),
			cmp.Compare(a.ref.Secret, b.ref.Secret),
			cmp.Compare(a.ref.Key, b.ref.Key),
		)
	})

	for _, entry := range ordered {
		status, action, err := provisionSecret(ctx, deps.Credentials, entry.ref, entry.required, dryRun)
		if err != nil {
			action = "missing"
			addErr("secret %s/%s key %q: %w", entry.ref.Namespace, entry.ref.Secret, entry.ref.Key, err)
		}
		status.Action = action
		report.Secrets = append(report.Secrets, status)
		switch {
		case action == "created":
			addWarning("created placeholder secret %s/%s key %q; rotate it before the first run", entry.ref.Namespace, entry.ref.Secret, entry.ref.Key)
			logger.Info("placeholder secret created", "namespace", entry.ref.Namespace, "secret", entry.ref.Secret, "key", entry.ref.Key)
		case status.Present && status.Placeholder && action != "created":
			addWarning("secret %s/%s key %q still holds the setup placeholder; rotate it before the first run", entry.ref.Namespace, entry.ref.Secret, entry.ref.Key)
		}
	}

	if dryRun {
		namespaces, err := deps.Policy.Allowed(ctx, cfg.Substrate.Atespace)
		switch {
		case err != nil:
			report.NamespacePolicy.Action = "missing"
			addErr("namespace policy for atespace %q: %v", cfg.Substrate.Atespace, err)
		case !slices.Contains(namespaces, cfg.Substrate.CredentialNamespace):
			report.NamespacePolicy.Action = "missing"
			addErr("namespace policy does not allow atespace %q to read namespace %q",
				cfg.Substrate.Atespace, cfg.Substrate.CredentialNamespace)
		default:
			report.NamespacePolicy = NamespacePolicyStatus{Granted: true, Action: "granted"}
		}

		if err := deps.Multica.WorkspaceReadable(ctx); err != nil {
			addErr("multica workspace is not readable: %v", err)
		} else {
			report.WorkspaceOK = true
		}
	} else {
		// Read first so an already-granted namespace is reported as unchanged and
		// does not emit a spurious restart warning. An absent ConfigMap or a
		// missing grant both take the write path.
		namespaces, allowedErr := deps.Policy.Allowed(ctx, cfg.Substrate.Atespace)
		if allowedErr == nil && slices.Contains(namespaces, cfg.Substrate.CredentialNamespace) {
			report.NamespacePolicy = NamespacePolicyStatus{Granted: true, Action: "granted"}
		} else if err := deps.Policy.EnsureAllowed(ctx, cfg.Substrate.Atespace, cfg.Substrate.CredentialNamespace); err != nil {
			report.NamespacePolicy.Action = "missing"
			addErr("grant namespace policy for atespace %q: %v", cfg.Substrate.Atespace, err)
		} else {
			report.NamespacePolicy = NamespacePolicyStatus{Granted: true, Action: "granted-by-setup"}
			reloadCredentialProvider(ctx, cfg, deps, addWarning, logger)
			logger.Info("namespace policy granted", "atespace", cfg.Substrate.Atespace, "namespace", cfg.Substrate.CredentialNamespace)
		}

		if len(hard) > 0 {
			// Never register a runtime whose template/secret/policy writes already
			// failed: the joined error reports the full sweep.
			report.RuntimeID = ""
			addWarning("runtime registration skipped because setup checks failed")
		} else {
			runtimeID, err := deps.Multica.Register(ctx, multicaclient.RegisterRequest{
				WorkspaceID: cfg.Multica.WorkspaceID,
				DeviceName:  cfg.Multica.BridgeName,
			})
			if err != nil {
				addErr("register runtime: %v", err)
			} else {
				report.RuntimeID = runtimeID
				report.WorkspaceOK = true
				report.AgentUpdateLines = agentUpdateLines(cfg.Bindings, runtimeID)
				logger.Info("runtime registered", "runtime_id", runtimeID)
			}
		}
	}

	return report, errors.Join(hard...)
}

// reloadCredentialProvider restarts the k8s.io credential provider Deployment
// after a namespace-policy grant: the provider loads the policy once at
// startup, so without a restart the fresh grant is invisible to egress rule
// resolution. The restart is best-effort — RBAC may deny it (the chart's
// default grants get/patch on the provider Deployment only), and the
// deployment name is configurable — in which case the operator restarts it
// manually and the warning says so.
func reloadCredentialProvider(ctx context.Context, cfg config.Config, deps Deps, addWarning func(string, ...any), logger *slog.Logger) {
	name := cfg.Substrate.CredentialProviderDeployment
	if deps.Deployments == nil || name == "" {
		addWarning("the credential provider loads the namespace policy once at startup; restart deployment %s/%s after this change",
			cfg.Substrate.CredentialProviderNamespace, name)
		return
	}
	if err := deps.Deployments.RestartDeployment(ctx, cfg.Substrate.CredentialProviderNamespace, name); err != nil {
		addWarning("credential-provider restart failed (%v); restart deployment %s/%s manually",
			err, cfg.Substrate.CredentialProviderNamespace, name)
		return
	}
	logger.Info("credential provider restarted", "namespace", cfg.Substrate.CredentialProviderNamespace, "deployment", name)
}

type secretID struct {
	namespace string
	name      string
	key       string
}

// provisionTemplate verifies (dry-run) or ensures (provision) one template and
// returns its report action.
func provisionTemplate(
	ctx context.Context,
	sub Substrate,
	spec substrate.TemplateSpec,
	dryRun bool,
	report *Report,
	addErr func(string, ...any),
	addWarning func(string, ...any),
	logger *slog.Logger,
) string {
	checkErr := sub.CheckTemplate(ctx, spec)

	if dryRun {
		switch {
		case checkErr == nil:
			report.AteapiOK = true
			return "verified"
		case errors.Is(checkErr, substrate.ErrNotFound):
			report.AteapiOK = true
			addErr("actor template %q is missing", spec.Name)
			return "missing"
		}
		if drift, ok := errors.AsType[*substrate.ErrTemplateDrift](checkErr); ok {
			report.AteapiOK = true
			addErr("actor template %q drifted in %s", drift.Name, strings.Join(drift.Fields, ", "))
			addWarning(templateDriftWarning, spec.Name)
			return "drift"
		}
		addErr("check actor template %q: %v", spec.Name, checkErr)
		return "missing"
	}

	action := "verified"
	switch {
	case checkErr == nil:
		report.AteapiOK = true
	case errors.Is(checkErr, substrate.ErrNotFound):
		report.AteapiOK = true
		action = "created"
	default:
		if _, ok := errors.AsType[*substrate.ErrTemplateDrift](checkErr); ok {
			report.AteapiOK = true
		} else {
			// Transient/unrecognized check failure: Ensure may still succeed
			// below, but the report must not present this as a clean verify.
			addWarning("actor template %q check failed before ensure: %v; the template was ensured anyway", spec.Name, checkErr)
		}
	}
	if err := sub.EnsureTemplate(ctx, spec); err != nil {
		return reportTemplateWriteError(spec.Name, err, addErr, addWarning)
	}
	report.AteapiOK = true
	if action == "created" {
		logger.Info("actor template created", "template", spec.Name)
	}
	return action
}

func reportTemplateWriteError(name string, err error, addErr func(string, ...any), addWarning func(string, ...any)) string {
	addErr("ensure actor template %q: %v", name, err)
	if _, ok := errors.AsType[*substrate.ErrTemplateDrift](err); ok {
		addWarning(templateDriftWarning, name)
		return "drift"
	}
	return "missing"
}

// provisionSecret reads one Secret key and, when required and outside
// dry-run, adds a placeholder only when the key is absent. Existing values are
// never overwritten: EnsureSecretIfKeyAbsent's create-only path keeps a real
// credential written concurrently after the read above intact. An absent
// optional ref (a git credential the operator never set) is reported as
// "missing" without failing: the runtime skips that egress rule, so public
// repositories clone anonymously.
func provisionSecret(ctx context.Context, creds substrate.Credentials, ref substrate.CredentialRef, required, dryRun bool) (SecretStatus, string, error) {
	status := SecretStatus{Namespace: ref.Namespace, Name: ref.Secret, Key: ref.Key}
	value, err := creds.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key)
	switch {
	case err == nil:
		status.Present = true
		status.Placeholder = value == substrate.PlaceholderSecretValue
		if status.Placeholder {
			return status, "placeholder", nil
		}
		return status, "verified", nil
	case !errors.Is(err, substrate.ErrNotFound) && !errors.Is(err, substrate.ErrSecretKeyMissing):
		return status, "missing", err
	}

	if dryRun {
		if !required {
			return status, "missing", nil
		}
		return status, "missing", fmt.Errorf("secret %s/%s key %q: %w",
			ref.Namespace, ref.Secret, ref.Key, substrate.ErrNotFound)
	}
	if !required {
		return status, "missing", nil
	}
	existing, present, err := creds.EnsureSecretIfKeyAbsent(ctx, ref.Namespace, ref.Secret, ref.Key, substrate.PlaceholderSecretValue)
	if err != nil {
		return status, "missing", err
	}
	if present {
		// A concurrent writer stored the key between our read and write; its
		// value is left untouched.
		status.Present = true
		status.Placeholder = existing == substrate.PlaceholderSecretValue
		if status.Placeholder {
			return status, "created", nil
		}
		return status, "verified", nil
	}
	status.Present = true
	status.Placeholder = true
	return status, "created", nil
}

// agentUpdateLines renders the operator command tying each bound agent to the
// new runtime. With no bindings, a single placeholder line shows the shape.
func agentUpdateLines(bindings map[string]config.Binding, runtimeID string) []string {
	agentIDs := make([]string, 0, len(bindings))
	for agentID := range bindings {
		agentIDs = append(agentIDs, agentID)
	}
	slices.Sort(agentIDs)
	if len(agentIDs) == 0 {
		return []string{"multica agent update <agent-id> --runtime-id " + runtimeID}
	}
	lines := make([]string, 0, len(agentIDs))
	for _, agentID := range agentIDs {
		lines = append(lines, fmt.Sprintf("multica agent update %s --runtime-id %s", agentID, runtimeID))
	}
	return lines
}
