package substrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

// AdapterOption tunes NewAdapter. WithInsecureGRPC and WithServerName are
// explicit overrides; the rest of the behavior is controlled by environment
// variables (see the extraction doc §1): SUBSTRATE_API_TOKEN_FILE,
// SUBSTRATE_API_CA_FILE, SUBSTRATE_API_INSECURE.
type AdapterOption func(*adapterConfig)

type adapterConfig struct {
	insecure   bool
	serverName string
}

// WithInsecureGRPC disables TLS (plaintext gRPC), for loopback/test only.
func WithInsecureGRPC() AdapterOption {
	return func(c *adapterConfig) { c.insecure = true }
}

// WithServerName overrides the TLS ServerName (SNI and certificate
// verification name) used to dial the API endpoint. It is needed when the
// endpoint is reached through a port-forward or another name than the serving
// certificate's SAN (for example "api.ate-system.svc"). It only affects TLS
// mode; plaintext dialing ignores it.
func WithServerName(name string) AdapterOption {
	return func(c *adapterConfig) { c.serverName = name }
}

// adapter implements Client by mapping one Client method onto one ateapi
// Control RPC. Every error is wrapped as "substrate: <method> <actor>: <err>".
type adapter struct {
	client   ateapi.ControlClient
	conn     *grpc.ClientConn
	atespace string
}

func (a *adapter) objectRef(name string) *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: a.atespace, Name: name}
}

// NewAdapter dials cfg.Substrate.APIEndpoint and returns a Client. The endpoint
// accepts "host:port", "https://host:port", "grpc://…", or "http://…". TLS is
// the default with system roots; SUBSTRATE_API_CA_FILE adds a custom CA bundle;
// SUBSTRATE_API_TOKEN_FILE (or the in-cluster projected SA token) supplies a
// bearer token. Insecure mode is enabled only by WithInsecureGRPC, an explicit
// "http://"/"grpc://" scheme on loopback, or SUBSTRATE_API_INSECURE=true.
func NewAdapter(cfg config.Config, opts ...AdapterOption) (Client, error) {
	ac := adapterConfig{}
	for _, o := range opts {
		o(&ac)
	}

	endpoint := strings.TrimSpace(cfg.Substrate.APIEndpoint)
	if endpoint == "" {
		return nil, errors.New("substrate: missing API endpoint")
	}

	scheme, target, err := splitEndpoint(endpoint)
	if err != nil {
		return nil, err
	}

	insecureMode := ac.insecure || envBool("SUBSTRATE_API_INSECURE")
	if scheme == "http" || scheme == "grpc" {
		// Plaintext scheme is only honored for loopback destinations (or an
		// explicit WithInsecureGRPC / SUBSTRATE_API_INSECURE override).
		insecureMode = true
	}

	dialOpts := []grpc.DialOption{}

	if insecureMode {
		if !ac.insecure && !envBool("SUBSTRATE_API_INSECURE") {
			if !isLoopbackHost(target) {
				return nil, fmt.Errorf("substrate: insecure API endpoint %q requires loopback or SUBSTRATE_API_INSECURE=true", target)
			}
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		tlsCfg, err := buildTLSConfig(target, ac.serverName)
		if err != nil {
			return nil, err
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
		// Only attach bearer credentials over an authenticated transport: a
		// token must never be sent over plaintext.
		if creds, ok := bearerTokenCreds(); ok {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(creds))
		}
	}

	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("substrate: dial API endpoint: %w", err)
	}

	return &adapter{
		client:   ateapi.NewControlClient(conn),
		conn:     conn,
		atespace: cfg.Substrate.Atespace,
	}, nil
}

// Close closes the underlying gRPC connection. Not part of Client.
func (a *adapter) Close() error {
	return a.conn.Close()
}

// mapState maps an ateapi ActorState to its state string; it never returns "NOTFOUND" — callers produce that after a NotFound check.
func mapState(s ateapi.ActorState) string {
	switch s {
	case ateapi.ActorState_ACTOR_STATE_RESUMING:
		return "RESUMING"
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		return "RUNNING"
	case ateapi.ActorState_ACTOR_STATE_SUSPENDING:
		return "SUSPENDING"
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
		return "SUSPENDED"
	case ateapi.ActorState_ACTOR_STATE_CRASHED:
		return "CRASHED"
	case ateapi.ActorState_ACTOR_STATE_DELETING:
		return "DELETING"
	case ateapi.ActorState_ACTOR_STATE_REVERTING:
		return "REVERTING"
	default:
		return StateUnspecified
	}
}

func stateFromActor(a *ateapi.Actor) ActorState {
	if a == nil || a.Status == nil {
		return ActorState{State: StateUnspecified}
	}
	return ActorState{State: mapState(a.Status.State)}
}

func isNotFound(err error) bool {
	return status.Code(err) == codes.NotFound
}

// readTemplate returns the existing template, or nil when it is absent. Other
// gRPC failures are returned as-is so callers wrap them with their method name.
func (a *adapter) readTemplate(ctx context.Context, name string) (*ateapi.ActorTemplate, error) {
	existing, err := a.client.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{
		ActorTemplate: a.objectRef(name),
	})
	switch {
	case isNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return existing, nil
}

func templateDriftError(name string, existing *ateapi.ActorTemplate, spec TemplateSpec) error {
	if fields := templateDrift(existing, spec); len(fields) > 0 {
		return &ErrTemplateDrift{Name: name, Fields: fields}
	}
	return nil
}

func (a *adapter) EnsureAtespace(ctx context.Context, atespace string) error {
	atespace = strings.TrimSpace(atespace)
	if atespace == "" {
		return errors.New("substrate: EnsureAtespace: empty atespace name")
	}
	_, err := a.client.CreateAtespace(ctx, &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{
			Metadata: &ateapi.ResourceMetadata{Name: atespace},
		},
	})
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return nil
		}
		return fmt.Errorf("substrate: EnsureAtespace %s: %w", atespace, err)
	}
	return nil
}

func (a *adapter) EnsureTemplate(ctx context.Context, spec TemplateSpec) error {
	name := spec.Name
	existing, err := a.readTemplate(ctx, name)
	switch {
	case err != nil:
		return fmt.Errorf("substrate: EnsureTemplate %s: %w", name, err)
	case existing != nil:
		// Exists: templates are immutable, so verify it matches and treat drift
		// as a hard error (never overwrite).
		return templateDriftError(name, existing, spec)
	}

	tpl, err := buildTemplate(a.atespace, spec)
	if err != nil {
		return fmt.Errorf("substrate: EnsureTemplate %s: %w", name, err)
	}
	if _, err := a.client.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{
		ActorTemplate: tpl,
	}); err != nil {
		if status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("substrate: EnsureTemplate %s: %w", name, err)
		}
		// Lost a create race: a concurrent writer created the template
		// first. Re-read the winner and run the same drift check as the
		// existing-template path (identical -> success, drift -> error);
		// never map the race to blind success.
		existing, err := a.readTemplate(ctx, name)
		switch {
		case err != nil:
			return fmt.Errorf("substrate: EnsureTemplate %s: %w", name, err)
		case existing == nil:
			return fmt.Errorf("substrate: EnsureTemplate %s: create reported AlreadyExists but the template is absent", name)
		}
		return templateDriftError(name, existing, spec)
	}
	return nil
}

func (a *adapter) CheckTemplate(ctx context.Context, spec TemplateSpec) error {
	name := spec.Name
	existing, err := a.readTemplate(ctx, name)
	switch {
	case err != nil:
		return fmt.Errorf("substrate: CheckTemplate %s: %w", name, err)
	case existing == nil:
		return fmt.Errorf("substrate: CheckTemplate %s: %w", name, ErrNotFound)
	}
	return templateDriftError(name, existing, spec)
}

// WaitForTemplateReady blocks until the named template's golden snapshot is
// built: new actors restore from it, and a claim racing the compile window
// parks placement until the snapshot exists (observed to 503 at the router
// ingress after the parking budget). It returns immediately when the template
// opted out of the golden snapshot, fails fast on the template reconciler's
// terminal build error, and errors when timeout elapses first. Mirrors
// substrate's own ate-setup WaitActorTemplateGolden.
func (a *adapter) WaitForTemplateReady(ctx context.Context, name string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	// The last Get error rides along in the timeout error: a wait that spent
	// its whole budget on a broken connection should say so, not point at the
	// template reconciler.
	var lastErr error
	for {
		template, err := a.readTemplate(ctx, name)
		lastErr = err
		if err == nil {
			if template == nil {
				lastErr = fmt.Errorf("substrate: template %q not found", name)
			} else {
				if template.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() ==
					ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
					// The template opted out: no golden snapshot will ever
					// appear, and none is needed.
					return nil
				}
				if template.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag().GetName() != "" {
					return nil
				}
				if msg := template.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage(); msg != "" {
					return fmt.Errorf("substrate: template %q golden snapshot failed: %s", name, msg)
				}
			}
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("substrate: timed out waiting for template %q golden snapshot: %w", name, lastErr)
			}
			return fmt.Errorf("substrate: timed out waiting for template %q golden snapshot", name)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(5*time.Second, time.Until(deadline))):
		}
	}
}

// templateDrift compares an existing template against spec and returns the
// human names of every field that differs (nil when identical). It compares
// the image digest, snapshot fidelity, container command/args/env, resource
// limits, and the egress trust-bundle volume/mount.
func templateDrift(existing *ateapi.ActorTemplate, spec TemplateSpec) []string {
	var fields []string

	if got := singleContainerImage(existing); got != spec.Image {
		fields = append(fields, "image")
	}

	// Snapshot fidelity. An invalid spec value is itself drift; never treat it
	// as the zero-value MEMORY fidelity.
	if want, err := mapFidelity(spec.SnapshotFidelity); err != nil ||
		existing.GetSnapshotConfig().GetPreferredFidelity() != want {
		fields = append(fields, "snapshot fidelity")
	}

	// Resource limits: compare the individual fields buildTemplate writes, not
	// whole protos, so unrelated future fields do not report drift.
	limits := existing.GetResources().GetLimits()
	if limits.GetMemoryBytes() != int64(spec.MemoryMB)<<20 {
		fields = append(fields, "memory")
	}
	if limits.GetCpuMillicores() != int64(spec.CPUMillis) {
		fields = append(fields, "cpu")
	}

	// Egress trust bundle: required iff spec.MountTrustBundle. The volume and
	// mount must both be present at the fixed path.
	c := singleContainer(existing)
	hasVolume := slices.ContainsFunc(existing.GetVolumes(), func(v *ateapi.Volume) bool {
		return v.GetName() == "egress-trust-bundle"
	})
	hasMount := false
	if c != nil {
		hasMount = slices.ContainsFunc(c.GetVolumeMounts(), func(m *ateapi.VolumeMount) bool {
			return m.GetName() == "egress-trust-bundle" && m.GetMountPath() == trustBundleMountPath
		})
	}
	if spec.MountTrustBundle {
		if !hasVolume || !hasMount {
			fields = append(fields, "trust bundle")
		}
	} else if hasVolume || hasMount {
		fields = append(fields, "trust bundle")
	}

	if c != nil {
		if !slices.Equal(c.Command, spec.Command) {
			fields = append(fields, "command")
		}
		if !slices.Equal(c.Args, spec.Args) {
			fields = append(fields, "args")
		}
		if !equalEnv(c.Env, spec.Env) {
			fields = append(fields, "env")
		}
	} else if len(spec.Command) > 0 || len(spec.Args) > 0 || len(spec.Env) > 0 {
		// A template with zero containers cannot carry the spec's
		// command/args/env: report the missing containers so the operator's
		// rename decision uses complete information.
		fields = append(fields, "containers")
	}
	return fields
}

func singleContainer(t *ateapi.ActorTemplate) *ateapi.Container {
	if t == nil || len(t.Containers) == 0 {
		return nil
	}
	return t.Containers[0]
}

func singleContainerImage(t *ateapi.ActorTemplate) string {
	if c := singleContainer(t); c != nil {
		return c.Image
	}
	return ""
}

func equalEnv(env []*ateapi.EnvVar, spec map[string]string) bool {
	if len(env) != len(spec) {
		return false
	}
	for _, e := range env {
		v, ok := spec[e.Name]
		if !ok || v != e.Value {
			return false
		}
	}
	return true
}

func (a *adapter) EnsureEgressPolicy(ctx context.Context, actorName string, rules []EgressRule) error {
	if len(rules) == 0 {
		return fmt.Errorf("substrate: EnsureEgressPolicy %s: empty rules (deny-all is the absence of policy)", actorName)
	}
	protoRules, err := buildEgressRules(rules)
	if err != nil {
		return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
	}

	existing, err := a.client.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{
		Actor: a.objectRef(actorName),
		Name:  "default",
	})
	switch {
	case isNotFound(err):
		policy := &ateapi.EgressPolicy{
			Metadata: &ateapi.ResourceMetadata{Atespace: a.atespace, Name: "default"},
			Rules:    protoRules,
		}
		if _, err := a.client.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
			Actor:        a.objectRef(actorName),
			EgressPolicy: policy,
		}); err != nil {
			if status.Code(err) != codes.AlreadyExists {
				return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
			}
			// Lost a create race: a concurrent writer created the policy
			// first. Re-read the winner and fall through to the
			// update-with-uid/version path below.
			existing, err = a.client.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{
				Actor: a.objectRef(actorName),
				Name:  "default",
			})
			if err != nil {
				return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
			}
		} else {
			return nil
		}
	case err != nil:
		return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
	}

	// Existing policy: full replacement with uid+version preconditions. A
	// concurrent writer bumping the version between our Get and Update yields
	// Conflict (codes.Aborted): re-read the winner and retry against its fresh
	// uid/version, mirroring EnsureSecret's bounded lost-race retry.
	for range ensureAttempts {
		existing.Rules = protoRules
		if _, err := a.client.UpdateActorEgressPolicy(ctx, &ateapi.UpdateActorEgressPolicyRequest{
			Actor:        a.objectRef(actorName),
			EgressPolicy: existing,
		}); err == nil {
			return nil
		} else if status.Code(err) != codes.Aborted {
			return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
		}
		// Lost the update race: re-read the fresh uid/version and retry.
		if err := sleepCtx(ctx, conflictRetryDelay); err != nil {
			return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
		}
		fresh, err := a.client.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{
			Actor: a.objectRef(actorName),
			Name:  "default",
		})
		if err != nil {
			return fmt.Errorf("substrate: EnsureEgressPolicy %s: %w", actorName, err)
		}
		existing = fresh
	}
	return fmt.Errorf("substrate: EnsureEgressPolicy %s: update conflict persists after %d attempts", actorName, ensureAttempts)
}

// HasEgressPolicy reports whether the Actor's singleton "default" egress
// policy exists. A missing actor or policy is false with nil error.
func (a *adapter) HasEgressPolicy(ctx context.Context, actorName string) (bool, error) {
	_, err := a.client.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{
		Actor: a.objectRef(actorName),
		Name:  "default",
	})
	switch {
	case isNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("substrate: HasEgressPolicy %s: %w", actorName, err)
	}
	return true, nil
}

func (a *adapter) CreateActor(ctx context.Context, actorName, templateName string) error {
	actor := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: a.atespace, Name: actorName},
		ActorTemplate: a.objectRef(templateName),
	}
	if _, err := a.client.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: actor}); err != nil {
		if isNotFound(err) {
			// The referenced template (or atespace) is absent. Surface the
			// sentinel so callers can self-heal: the orchestrator's
			// claim-time provisioning memo must drop for this template, so
			// the next claim re-provisions it instead of failing every run
			// until restart.
			return fmt.Errorf("substrate: CreateActor %s: %w", actorName, ErrNotFound)
		}
		if status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("substrate: CreateActor %s: %w", actorName, err)
		}
		// Lost a create race: a concurrent writer created the actor first.
		// Re-read the actor's state and re-run the reconciliation decision:
		// only an actor built from the SAME template is success; one from a
		// different template must not be masked as success.
		existing, err := a.client.GetActor(ctx, &ateapi.GetActorRequest{Actor: a.objectRef(actorName)})
		if err != nil {
			return fmt.Errorf("substrate: CreateActor %s: %w", actorName, err)
		}
		got := ""
		if ref := existing.GetActorTemplate(); ref != nil {
			got = ref.Name
		}
		if got != templateName {
			return fmt.Errorf("substrate: CreateActor %s: already exists with template %q, want %q", actorName, got, templateName)
		}
		return nil
	}
	return nil
}

func (a *adapter) ResumeActor(ctx context.Context, actorName string) (ActorState, error) {
	resp, err := a.client.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: a.objectRef(actorName)})
	if err != nil {
		if isNotFound(err) {
			return ActorState{State: StateNotFound}, nil
		}
		return ActorState{}, fmt.Errorf("substrate: ResumeActor %s: %w", actorName, err)
	}
	return stateFromActor(resp.Actor), nil
}

func (a *adapter) ActorState(ctx context.Context, actorName string) (ActorState, error) {
	actor, err := a.client.GetActor(ctx, &ateapi.GetActorRequest{Actor: a.objectRef(actorName)})
	if err != nil {
		if isNotFound(err) {
			return ActorState{State: StateNotFound}, nil
		}
		return ActorState{}, fmt.Errorf("substrate: ActorState %s: %w", actorName, err)
	}
	return stateFromActor(actor), nil
}

func (a *adapter) SuspendActor(ctx context.Context, actorName string, synchronous bool) error {
	mode := ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS
	if synchronous {
		mode = ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS
	}
	_, err := a.client.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor:   a.objectRef(actorName),
		Options: &ateapi.SuspendOptions{Mode: mode},
	})
	if err != nil {
		if isNotFound(err) {
			return fmt.Errorf("substrate: SuspendActor %s: %w", actorName, ErrNotFound)
		}
		return fmt.Errorf("substrate: SuspendActor %s: %w", actorName, err)
	}
	return nil
}

func (a *adapter) RevertActor(ctx context.Context, actorName string) error {
	if _, err := a.client.RevertActor(ctx, &ateapi.RevertActorRequest{Actor: a.objectRef(actorName)}); err != nil {
		if isNotFound(err) {
			return fmt.Errorf("substrate: RevertActor %s: %w", actorName, ErrNotFound)
		}
		return fmt.Errorf("substrate: RevertActor %s: %w", actorName, err)
	}
	return nil
}

func (a *adapter) DeleteActor(ctx context.Context, actorName string) error {
	if _, err := a.client.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: a.objectRef(actorName)}); err != nil {
		if isNotFound(err) {
			return fmt.Errorf("substrate: DeleteActor %s: %w", actorName, ErrNotFound)
		}
		return fmt.Errorf("substrate: DeleteActor %s: %w", actorName, err)
	}
	return nil
}

// ensure adapter satisfies Client.
var _ Client = (*adapter)(nil)
