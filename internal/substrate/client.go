// Package substrate implements the runtime's client for Agent Substrate's
// ateapi control plane: the actor/template/egress-policy Client, the atenet
// router ingress HTTP client, and K8s Secret-backed credentials.
//
// The adapter imports the pinned `go.ate.dev/substrate/api/ateapi/v1`
// stubs directly; nothing here imports Substrate or Multica internal packages.
// The in-memory test double lives in internal/substrate/substratetest.
package substrate

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ActorState is a normalized snapshot of an Actor's lifecycle state.
type ActorState struct {
	// State is one of "RESUMING", "RUNNING", "SUSPENDING", "SUSPENDED",
	// "CRASHED", "DELETING", "REVERTING", "NOTFOUND", or "UNSPECIFIED".
	// "NOTFOUND" means the actor does not exist; "UNSPECIFIED" means the server
	// returned an actor without a recognizable state.
	State string

	// Worker is the assigned worker's pod IP, when the actor is RUNNING.
	Worker string
}

// StateNotFound is the actor state reported when the actor does not exist.
const StateNotFound = "NOTFOUND"

// ErrNotFound is the sentinel returned when an actor, ActorTemplate, Secret,
// or policy does not exist. Read calls (ActorState/ResumeActor) instead report
// State == StateNotFound.
var ErrNotFound = errors.New("substrate: not found")

// IsResourceExhausted reports whether err is a gRPC ResourceExhausted
// failure: the pool scheduler temporarily has no room for the actor (other
// actors' snapshots occupy the workers). Like the router's own resumer, the
// orchestrator treats it as transient and retries within the run deadline.
func IsResourceExhausted(err error) bool {
	return status.Code(err) == codes.ResourceExhausted
}

// StateUnspecified marks a server response that carried no recognizable state.
const StateUnspecified = "UNSPECIFIED"

// TemplateSpec describes an immutable ActorTemplate to ensure.
type TemplateSpec struct {
	Name  string
	Image string // must be pinned by digest: "…@sha256:<64 hex chars>"

	MemoryMB  int32 // >0; converted to memory_bytes (MiB)
	CPUMillis int32 // >0 and <= 999999 mCPU

	// SnapshotFidelity maps to the ateapi SnapshotFidelity enum: "MEMORY"
	// (default), "VOLUMES", or "ROOTFS".
	SnapshotFidelity string

	Command []string
	Args    []string

	// Env is set as template-level container env. Because ateapi has no
	// per-Actor env override, a value like OPENCODE_SERVER_PASSWORD is shared
	// per-profile via the template (see the extraction doc §5). The image's
	// baked listen port is authoritative; any port is conveyed as env here.
	Env map[string]string

	// MountTrustBundle mounts egress-mitm + system-roots trust bundles at
	// /run/ate/egress-trust-bundle/trust-bundle.pem so https interception works.
	MountTrustBundle bool
}

// EgressRule is one https replaceHeaders egress rule.
type EgressRule struct {
	Hostnames []string
	Header    string
	Prefix    string // "Basic " or "Bearer "
	// CredentialURI is a k8s.io provider URI of the form
	// ate-secret://k8s.io/default/<namespace>/<secret>/<key>.
	CredentialURI string
}

// CredentialRef points at one key in a K8s Secret an EgressRule references.
type CredentialRef struct {
	Namespace string
	Secret    string
	Key       string
}

// ErrTemplateDrift is returned by EnsureTemplate when a template with the same
// name already exists but differs from spec. Templates are immutable on
// ateapi, so a drift cannot be fixed by overwriting; the operator must use a
// new template name. The error names every diverging field.
type ErrTemplateDrift struct {
	Name   string
	Fields []string
}

func (e *ErrTemplateDrift) Error() string {
	return fmt.Sprintf("substrate: template %q exists but drifted in %s; use a new template name",
		e.Name, strings.Join(e.Fields, ", "))
}

// Client maps one-to-one onto the ateapi Control RPCs (verified names below).
type Client interface {
	// EnsureTemplate idempotently ensures an ActorTemplate exists
	// (CreateActorTemplate when GetActorTemplate is NotFound). When a template
	// of the same name already exists but differs, it returns *ErrTemplateDrift.
	EnsureTemplate(ctx context.Context, spec TemplateSpec) error

	// CheckTemplate is the read-only counterpart of EnsureTemplate: it returns
	// nil when the template exists and matches spec, *ErrTemplateDrift when it
	// differs, and ErrNotFound (errors.Is-compatible) when it is absent. It
	// never creates or updates anything.
	CheckTemplate(ctx context.Context, spec TemplateSpec) error

	// WaitForTemplateReady blocks until the named template's golden snapshot
	// is built (new actors restore from it). It returns immediately when the
	// template opted out of the golden snapshot, fails fast on a terminal
	// build error, and reports an error when the timeout elapses first.
	WaitForTemplateReady(ctx context.Context, name string, timeout time.Duration) error

	// EnsureAtespace idempotently ensures an Atespace exists (CreateAtespace;
	// gRPC AlreadyExists is success). It must run before any atespaced resource
	// (templates, actors, policies) is created.
	EnsureAtespace(ctx context.Context, atespace string) error

	// EnsureEgressPolicy idempotently upserts an Actor's singleton "default"
	// policy (CreateActorEgressPolicy when absent, else UpdateActorEgressPolicy).
	// An empty rules slice is an error (deny-all is the absence of policy).
	EnsureEgressPolicy(ctx context.Context, actorName string, rules []EgressRule) error

	// HasEgressPolicy reports whether the Actor's singleton "default" egress
	// policy exists (GetActorEgressPolicy; NotFound is false with nil error).
	// The ateapi has no policy-delete RPC — deny-all is the absence of a
	// policy, and a policy only dies with its Actor — so a caller that
	// computes an empty rule set must check this before treating the actor as
	// deny-all: a live policy from an earlier run would keep applying.
	HasEgressPolicy(ctx context.Context, actorName string) (bool, error)

	// CreateActor creates an Actor from a template.
	CreateActor(ctx context.Context, actorName, templateName string) error

	// ResumeActor resumes a suspended actor and returns its state. A missing
	// actor reports State == "NOTFOUND" with a nil error.
	ResumeActor(ctx context.Context, actorName string) (ActorState, error)

	// ActorState returns the actor's current state (GetActor). A missing actor
	// reports State == "NOTFOUND" with a nil error.
	ActorState(ctx context.Context, actorName string) (ActorState, error)

	// SuspendActor suspends an actor; synchronous selects a durable snapshot.
	SuspendActor(ctx context.Context, actorName string, synchronous bool) error

	// RevertActor reverts a crashed/suspended actor to its durable snapshot.
	RevertActor(ctx context.Context, actorName string) error

	// DeleteActor deletes an actor.
	DeleteActor(ctx context.Context, actorName string) error
}
