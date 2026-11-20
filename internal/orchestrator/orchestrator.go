// Package orchestrator drives one Multica run from claim to completion: it
// persists the run journal-first, ensures the Substrate actor and provider
// session exist, prepares a fresh actor's workspace, submits the turn with
// at-most-once semantics, streams the provider event feed as transcripts, and
// finalizes the run. Runs execute concurrently under a bounded semaphore; the
// claim loop and heartbeat loop are owned here so a slow run never blocks
// either.
package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Run status values used by the orchestrator. The journal stores these as
// opaque strings; the full state machine is
// claimed -> submitting -> streaming -> finalizing -> done/failed.
const (
	statusClaimed    journal.RunStatus = "claimed"
	statusSubmitting journal.RunStatus = "submitting"
	statusStreaming  journal.RunStatus = "streaming"
	statusFinalizing journal.RunStatus = "finalizing"
	statusFailed     journal.RunStatus = "failed"
	statusDone       journal.RunStatus = "done"
	statusCancelled  journal.RunStatus = "cancelled"
)

// workspaceDir is the actor working directory. The image creates it empty;
// both fresh and resumed provider sessions run there.
const workspaceDir = "/workspace"

// sessionOpts builds the provider session options for a profile: every
// session (fresh start or re-attach) runs in the shared workspace dir. When
// model is non-empty it overrides the profile's model (the claim's
// agent.model, which the Multica model picker feeds from this bridge's
// catalog).
func (o *Orchestrator) sessionOpts(p config.Profile) provider.SessionOpts {
	return o.sessionModelOpts(p, "")
}

func (o *Orchestrator) sessionModelOpts(p config.Profile, model string) provider.SessionOpts {
	if strings.TrimSpace(model) == "" {
		model = p.Model
	}
	return provider.SessionOpts{
		Model:   model,
		Agents:  append([]string(nil), p.Agents...),
		Workdir: workspaceDir,
	}
}

// resolveTemplate returns the profile with its base actor_template name
// replaced by the versioned template name derived from every template input
// (image, limits, fidelity, env), the resolved spec, and the spec's warnings.
// Setup derives the same name from the same config, so both sides agree
// without shared state.
func (o *Orchestrator) resolveTemplate(live config.Config, p config.Profile) (config.Profile, substrate.TemplateSpec, []string, error) {
	base := strings.TrimSpace(p.ActorTemplate)
	if base == "" {
		return p, substrate.TemplateSpec{}, nil, errors.New("profile has no actor_template")
	}
	spec, warnings, err := substrate.ActorTemplateSpec(live, base)
	if err != nil {
		return p, substrate.TemplateSpec{}, nil, err
	}
	p.ActorTemplate = spec.Name
	return p, spec, warnings, nil
}

// ensureTemplateAtClaim idempotently provisions the resolved versioned
// template before actor creation, then waits for its golden snapshot so the
// claim does not race the compile (a claim parked on placement 503s at the
// router ingress). Memoized per process per template name: the inputs are
// config-frozen, so one success covers the process lifetime and later claims
// pay no substrate read. Failures are not memoized — the next claim retries —
// and a template deleted after a memoized success (an operator's manual
// cleanup can hit the live one) is detected at actor creation: the NotFound
// drops the memo (invalidateTemplateEnsured), so the claim after that
// re-provisions instead of failing until restart. Both paths are the
// self-heal.
func (o *Orchestrator) ensureTemplateAtClaim(ctx context.Context, spec substrate.TemplateSpec) error {
	o.templatesMu.Lock()
	if o.templatesEnsured == nil {
		o.templatesEnsured = map[string]bool{}
	}
	ensured := o.templatesEnsured[spec.Name]
	o.templatesMu.Unlock()
	if ensured {
		return nil
	}
	if err := o.Substrate.EnsureTemplate(ctx, spec); err != nil {
		return fmt.Errorf("ensure actor template %q: %w", spec.Name, err)
	}
	if err := o.Substrate.WaitForTemplateReady(ctx, spec.Name, o.Cfg.Substrate.RunDeadline); err != nil {
		return fmt.Errorf("wait actor template %q golden snapshot: %w", spec.Name, err)
	}
	o.templatesMu.Lock()
	o.templatesEnsured[spec.Name] = true
	o.templatesMu.Unlock()
	o.logger.Info("actor template ensured at claim time", "template", spec.Name)
	return nil
}

// invalidateTemplateEnsured drops the claim-time provisioning memo for one
// versioned template name, so the next claim re-runs EnsureTemplate. Called
// when actor creation reports the template absent: the server-side state is
// not config-frozen, so a memoized success can go stale.
func (o *Orchestrator) invalidateTemplateEnsured(name string) {
	o.templatesMu.Lock()
	defer o.templatesMu.Unlock()
	delete(o.templatesEnsured, name)
}

// RunDeadlineFallback is the run deadline applied when the config leaves
// Substrate.RunDeadline non-positive. Exported so the shutdown drain window
// (cmd/multica-substrate) derives from the same value the orchestrator
// actually applies.
const RunDeadlineFallback = time.Hour

// Default submission-recovery cadence. Tests shorten these via the unexported
// fields so no wall-clock sleep is required.
const (
	defaultSubmitAttempts = 3
	defaultSubmitInterval = 40 * time.Second
	// defaultSubmitWindow is the dual-use submission-recovery budget: it caps
	// the live ambiguous-submission search (recoverSubmit) and, after a
	// restart, how old a pending submission may still be resolved
	// (reconcileSubmitting).
	defaultSubmitWindow = 2 * time.Minute
)

const (
	defaultCursorFlushInterval = 500 * time.Millisecond
	defaultTranscriptAttempts  = 3
	defaultTranscriptBackoff   = 100 * time.Millisecond
)

// Default cancel/reconcile cadence; tests override via the unexported fields.
const (
	defaultCancelWait = 60 * time.Second
	// defaultActorSettleInterval is the poll cadence while waiting for a
	// transitional actor state to settle into one the state machine acts on.
	defaultActorSettleInterval = 500 * time.Millisecond
	// reconcileCancelWait caps the settle wait during a startup sweep: a
	// cancelled turn that will not report in that window must not delay the
	// bridge from serving.
	reconcileCancelWait   = 5 * time.Second
	defaultTTLInterval    = time.Hour
	reconcileExpiredGrace = time.Minute
)

// Default session (re)attach retry budget. Design §4.3: transient router
// errors during a re-attach retry with backoff within the run deadline
// instead of terminally failing a recoverable run.
const (
	defaultAttachAttempts = 3
	defaultAttachBackoff  = time.Second
)

// defaultRecoveredTurnWait bounds the WaitIdle probe on recovery: an idle
// return means the turn settled while the bridge was down (finalize from
// history); expiry means the turn is still running (stream it live). The
// budget trades probe time against missed live events for still-running
// turns.
const defaultRecoveredTurnWait = 5 * time.Second

// failureTeardownTimeout bounds the detached teardown of a failed run (journal
// mark, actor suspend, failure report). It is detached from the run context
// because the run deadline and the failure can expire simultaneously:
// ClaimLoop derives both from the same RunDeadline, so the stream deadline
// fires on an already-expired context and every teardown step must still run.
const failureTeardownTimeout = 30 * time.Second

// Metrics is the orchestrator's optional instrumentation sink. It is defined
// here (not imported) so the orchestrator never depends on a metrics backend;
// internal/metrics implements it and a nil sink disables everything.
type Metrics interface {
	IncRunState(state string)
	// (+1 on start, -1 on release.)
	IncRunsInFlight(delta int)
	ObserveClaimToActor(seconds float64)
	ObserveActorResume(seconds float64)
	ObserveSSEEventLag(seconds float64)
	IncTranscriptPostFailure()
	IncReconcile(result string)
}

// Deps is the set of collaborators the orchestrator needs. It is a struct (not
// a positional constructor) so later tasks can extend wiring without breaking
// callers.
type Deps struct {
	Store       journal.Store
	Multica     multicaclient.Client
	Substrate   substrate.Client
	Credentials substrate.Credentials
	// ProviderFor builds the provider for one profile and actor. The actor is
	// required because the provider talks to that actor through the router.
	ProviderFor func(profile, actorName string) (provider.Provider, error)
	Cfg         config.Config
	// Metrics is optional instrumentation; nil disables it.
	Metrics Metrics
	// Logger is optional; nil discards.
	Logger *slog.Logger
}

// Orchestrator implements the claim -> submission pipeline.
type Orchestrator struct {
	Store       journal.Store
	Multica     multicaclient.Client
	Substrate   substrate.Client
	Credentials substrate.Credentials
	ProviderFor func(profile, actorName string) (provider.Provider, error)
	Cfg         config.Config

	metrics Metrics
	logger  *slog.Logger

	// actorLocks serializes HandleTask per actor name. Its zero value is
	// ready; keys are added lazily.
	actorLocks actorLocks

	// liveCfg is the reloadable configuration overlay (profiles, bindings and
	// default_profile only). resolveProfile reads it atomically; Cfg stays
	// immutable after New.
	liveCfg atomic.Pointer[config.Config]
	// multicaEgressHost is the hostname-only Multica server target used by the
	// per-actor egress policy. It is parsed once in New because server_url is
	// not reloadable.
	multicaEgressHost string
	// lastHeartbeatNanos is the UnixNano time of the last successful Multica
	// heartbeat (zero when none has succeeded).
	lastHeartbeatNanos atomic.Int64

	// submitAttempts is the total number of history checks (including the
	// immediate one) made after an ambiguous SendPrompt.
	submitAttempts int
	// submitInterval is the delay between history checks.
	submitInterval time.Duration
	// submitWindow bounds the total recovery time.
	submitWindow time.Duration

	// cursorFlushInterval bounds how often the streamed event cursor is
	// persisted (at most once per interval, plus a final flush).
	cursorFlushInterval time.Duration
	// transcriptAttempts is the total number of PostTranscript attempts per
	// event.
	transcriptAttempts int
	// transcriptBackoff is the delay between transcript post attempts.
	transcriptBackoff time.Duration
	heartbeatInterval time.Duration
	// cancelWait bounds how long cancelRun waits for a terminal event after
	// aborting the provider turn.
	cancelWait time.Duration
	// taskStatusInterval is the cadence at which a streaming run polls Multica
	// for cancellation/deletion/server-side termination.
	taskStatusInterval time.Duration
	// ttlInterval is the actor TTL reaper's sweep cadence.
	ttlInterval         time.Duration
	actorSettleInterval time.Duration
	// attachAttempts is the number of session (re)attach attempts before
	// giving up; attachBackoff is the base delay between them.
	attachAttempts int
	attachBackoff  time.Duration
	// recoveredTurnWait bounds the WaitIdle probe on recovery.
	recoveredTurnWait time.Duration
	// idleWatch is how long a silent event stream is tolerated before the
	// agent-loop probe; zero uses the default.
	idleWatch time.Duration
	// runsCtx parents every run goroutine's context. It is detached from the
	// claim context (a claim-loop error must not kill in-flight work) but
	// CancelRuns can still cut it: a run wedged past its own deadline must
	// not hold the shutdown drain (and the pod's grace period) hostage.
	// runsCtx and cancelRuns are created once in New and never replaced.
	runsCtx    context.Context
	cancelRuns context.CancelFunc
	// wedgedInterval and wedgedGrace tune the wedged-run watchdog (zero
	// uses the defaults); tests shorten them.
	wedgedInterval time.Duration
	wedgedGrace    time.Duration
	// templatesEnsured memoizes claim-time template provisioning by
	// versioned template name; templatesMu guards it.
	templatesMu      sync.Mutex
	templatesEnsured map[string]bool
	// sem bounds concurrent runs (acquired before each run goroutine).
	sem chan struct{}
}

// actorLocks is a keyed lock set, one lock per actor name. Entity-named
// actors (chat sessions/issues) can be claimed concurrently; HandleTask holds
// the lock for its whole body so the runs never share one provider session.
// Locks are buffered-1 channels acquired with a select over the slot and the
// waiting context's Done: a waiter honors its own deadline instead of pinning
// a concurrency slot past it, so the run fails at its own deadline and
// ClaimLoop reports it rather than blocking until the holder finishes.
//
// An entry is dropped when its last holder releases and no waiter is parked
// (or parking) on it, so the map tracks only actors with live or pending
// runs instead of growing with the workspace's entity count over the process
// lifetime.
type actorLocks struct {
	mu    sync.Mutex
	locks map[string]*actorLock
}

// actorLock is one actor's lock slot: the channel's buffered token is the
// hold, and waiters counts lock calls parked in the acquire select. It is
// incremented under the map mutex before parking, so a release can prune the
// map entry only when no one can still hold a reference to the slot.
type actorLock struct {
	ch      chan struct{}
	waiters int
}

// lock waits for name's lock slot or for ctx to expire, returning the unlock
// function (a slot release) or ctx's error.
func (a *actorLocks) lock(ctx context.Context, name string) (func(), error) {
	a.mu.Lock()
	if a.locks == nil {
		a.locks = make(map[string]*actorLock)
	}
	l, ok := a.locks[name]
	if !ok {
		l = &actorLock{ch: make(chan struct{}, 1)}
		a.locks[name] = l
	}
	l.waiters++
	a.mu.Unlock()

	select {
	case l.ch <- struct{}{}:
		a.mu.Lock()
		l.waiters--
		a.mu.Unlock()
		return func() { a.release(name, l) }, nil
	case <-ctx.Done():
		a.mu.Lock()
		l.waiters--
		// A waiter that gives up is the last reference only when the slot
		// is unheld; drop the dead entry instead of pinning it forever.
		if l.waiters == 0 && len(l.ch) == 0 {
			delete(a.locks, name)
		}
		a.mu.Unlock()
		return nil, ctx.Err()
	}
}

// release frees the slot and prunes the map entry when no waiter remains.
func (a *actorLocks) release(name string, l *actorLock) {
	a.mu.Lock()
	defer a.mu.Unlock()
	<-l.ch
	if l.waiters == 0 {
		// No lock call is parked (or parking) on l: the next caller for
		// this actor builds a fresh entry, so the map does not pin every
		// entity the process has ever served.
		delete(a.locks, name)
	}
}

// New builds an Orchestrator and applies the default recovery cadence and
// configuration defaults.
func New(d Deps) *Orchestrator {
	o := &Orchestrator{
		Store:               d.Store,
		Multica:             d.Multica,
		Substrate:           d.Substrate,
		Credentials:         d.Credentials,
		ProviderFor:         d.ProviderFor,
		Cfg:                 d.Cfg,
		metrics:             d.Metrics,
		logger:              d.Logger,
		submitAttempts:      defaultSubmitAttempts,
		submitInterval:      defaultSubmitInterval,
		submitWindow:        defaultSubmitWindow,
		cursorFlushInterval: defaultCursorFlushInterval,
		transcriptAttempts:  defaultTranscriptAttempts,
		transcriptBackoff:   defaultTranscriptBackoff,
		heartbeatInterval:   multicaclient.HeartbeatInterval,
		cancelWait:          defaultCancelWait,
		taskStatusInterval:  defaultStatusPollInterval,
		ttlInterval:         defaultTTLInterval,
		actorSettleInterval: defaultActorSettleInterval,
		attachAttempts:      defaultAttachAttempts,
		attachBackoff:       defaultAttachBackoff,
		recoveredTurnWait:   defaultRecoveredTurnWait,
		idleWatch:           defaultIdleWatchThreshold,
		multicaEgressHost:   substrate.EgressHostFromURL(d.Cfg.Multica.ServerURL),
	}
	o.runsCtx, o.cancelRuns = context.WithCancel(context.Background())
	if o.Cfg.Substrate.RunDeadline <= 0 {
		o.Cfg.Substrate.RunDeadline = RunDeadlineFallback
	}
	if o.logger == nil {
		o.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.multicaEgressHost == "" {
		o.logger.Warn("multica server_url has no parseable host; no Multica egress rule will be created")
	}
	concurrency := o.Cfg.Multica.MaxConcurrency
	if concurrency < 1 {
		concurrency = 3
	}
	o.sem = make(chan struct{}, concurrency)
	return o
}

// HandleTask executes one claimed task's pipeline:
//
//	journal CreateRun(claimed) -> resolve profile -> ensureActor ->
//	bootstrap (fresh actors only) -> submitTurn -> streamLoop -> finalize.
//
// Streaming completion is turn_end only; message_part alone never finishes a
// run. Any error before or after submission marks the run failed (when it
// exists) and is returned for ClaimLoop to report via FailTask. HandleTask is
// safe to call concurrently for different runs: all per-run state is local,
// and runs that map to the same actor (entity-named actors) are serialized on
// a per-actor lock for the whole body.
func (o *Orchestrator) HandleTask(ctx context.Context, task multicaclient.Task) (err error) {
	claimStart := time.Now()

	// Profile resolution is pure (no side effects) and is required to compute
	// the run's fingerprint, so it happens before the journal write.
	profileName, profile, binding, live, err := o.resolveProfile(task.AgentID)
	if err != nil {
		return err
	}
	// The versioned template name (base + hash of every template input) goes
	// into the fingerprint, so an actor under a changed template is recreated.
	profile, templateSpec, templateWarnings, err := o.resolveTemplate(live, profile)
	if err != nil {
		return fmt.Errorf("orchestrator: resolve actor template: %w", err)
	}
	// Provision the template before actor creation: the template is normally
	// created by setup, so an actor-image bump or a profile change would
	// otherwise fail every claim with "actor template not found" until the
	// operator re-runs setup. Memoized per process; the first claim after a
	// change self-heals.
	if err := o.ensureTemplateAtClaim(ctx, templateSpec); err != nil {
		return fmt.Errorf("orchestrator: ensure actor template: %w", err)
	}

	// The claim's per-agent model must be one this runtime offers (a
	// profile's model — exactly what the model catalog reports). Anything
	// else would start the provider session on an arbitrary model on the
	// operator's gateway, so it falls back to the profile's model with a
	// prompt notice. Blanked before the payload marshal, so the journal
	// records the effective model.
	var agentNotices []string
	agentNotices = append(agentNotices, templateWarnings...)
	if task.AgentModel != "" && !modelOffered(live, task.AgentModel) {
		o.logger.Warn("claim requests an unlisted model; using the profile's model",
			"task", task.TaskID, "model", task.AgentModel)
		agentNotices = append(agentNotices, fmt.Sprintf("model %q is not offered by this runtime; the profile's model is used", task.AgentModel))
		task.AgentModel = ""
	}

	// Issue tasks are hydrated (a read with the task-scoped credential) before
	// the run is journaled, so the revision marker used by the surface
	// transitions is durable. Chat and squad tasks have no issue revision.
	if task.Kind == journal.RunKindIssue {
		hydrated, _, err := o.Multica.HydrateIssue(ctx, task)
		if err != nil {
			// No journal write yet: the claim is simply failed.
			return fmt.Errorf("orchestrator: hydrate issue for task %q: %w", task.TaskID, err)
		}
		task = hydrated
	}

	// The durable payload is a copy with AgentMCPConfig blanked: no recovery
	// path ever reads the field (only materializeAgentConfig uses it, live),
	// journal.SanitizePayload cannot see inside the opaque blob, and its
	// header values may carry credential material — so it must not persist.
	payloadTask := task
	payloadTask.AgentMCPConfig = nil
	payload, err := json.Marshal(payloadTask)
	if err != nil {
		return fmt.Errorf("orchestrator: marshal task payload: %w", err)
	}

	now := time.Now().UTC()
	currentFP := journal.Fingerprint(profileName, profile, task.RepoURL, task.Branch)
	actorName := actorNameFor(task, &journal.Run{TaskID: task.TaskID})
	// The name doubles as the continuity key; reject bad server data before any durable write (see validateActorName).
	if err := validateActorName(actorName); err != nil {
		return err
	}
	// The clone prompt interpolates the repository URL into a shell command,
	// and egress is https-only by construction: the same reject-don't-sanitize
	// rule applies (see validateRepoURL).
	if err := validateRepoURL(task.RepoURL); err != nil {
		return err
	}
	// Serialize per actor (see actorLocks): held until return, so journal
	// writes for this actor cannot interleave either. The wait honors the run
	// context, so a run whose deadline expires behind another run's turn
	// fails here instead of occupying its slot indefinitely.
	unlockActor, err := o.actorLocks.lock(ctx, actorName)
	if err != nil {
		return fmt.Errorf("orchestrator: wait for actor %q: %w", actorName, err)
	}
	defer unlockActor()
	r := journal.Run{
		ID:            task.RunID,
		TaskID:        task.TaskID,
		Kind:          journal.RunKind(task.Kind),
		WorkspaceID:   task.WorkspaceID,
		AgentID:       task.AgentID,
		Profile:       profileName,
		Fingerprint:   currentFP,
		ActorName:     actorName,
		IssueRevision: task.IssueRevision,
		Payload:       journal.SanitizePayload(payload),
		Deadline:      now.Add(o.Cfg.Substrate.RunDeadline),
		Status:        statusClaimed,
	}

	// Seed durable actor state from the actor's most recent run. A brand-new
	// actor keeps an empty fingerprint and session ID (forcing CreateActor and
	// a fresh provider session); an existing actor's stored state makes the
	// fingerprint-match / mismatch and Attach branches reachable in production.
	prior, ok, err := o.Store.LatestRunByActor(ctx, actorName)
	if err != nil {
		return fmt.Errorf("orchestrator: latest run for actor %q: %w", actorName, err)
	}
	if ok && prior.ID != task.RunID {
		r.ActorName = prior.ActorName
		r.Fingerprint = prior.Fingerprint
		r.ProviderSessionID = prior.ProviderSessionID
	}

	if err := o.Store.CreateRun(ctx, r); err != nil {
		return fmt.Errorf("orchestrator: create run %q: %w", r.ID, err)
	}

	sess, fresh, err := o.ensureActor(ctx, &r, task, profile, binding.Credentials)
	o.observeClaimToActor(time.Since(claimStart).Seconds())
	if err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}

	// The provider session owns goroutines and streaming machinery; every
	// failure path from here on must close it or the leak outlives the run.
	// The close-on-error is deferred once here instead of at each failure
	// site, and uses a detached context because the run deadline and the
	// failure can expire together. The success path closes explicitly below;
	// deferred close runs only on error, so no double-close.
	defer func() {
		if err != nil {
			_ = sess.Close(context.WithoutCancel(ctx))
		}
	}()

	// Any failure after the actor exists must not leave it RUNNING until the
	// TTL sweep: reconciliation ignores terminal runs, so a leaked actor burns
	// compute up to ActorTTL. Suspend best-effort on a detached context (the
	// run context may already be expired); remote terminations own their own
	// teardown. Deferred immediately after ensureActor so every later failure
	// path is covered uniformly.
	defer func() {
		if err == nil || isRemoteTermination(err) || r.ActorName == "" {
			return
		}
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
		defer scancel()
		_ = o.Substrate.SuspendActor(sctx, r.ActorName, false)
	}()

	// The task credential is a short-lived per-actor Secret the egress gateway
	// resolves for attachment downloads (spec §5.2). Write it before the actor
	// can fetch anything, and blank it on every return path with a detached
	// context so a cancelled run still revokes it.
	if err := o.RotateTaskToken(ctx, r.ActorName, task); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
		defer cancel()
		_ = o.ClearTaskToken(cctx, r.ActorName)
	}()

	// Materialize the claimed agent's skills and MCP servers into the actor
	// workspace and repoint the bridge's owned config keys. Done every run
	// (fresh or resumed): a previous agent's materialization must not
	// survive into this agent's turn. Notices (dropped MCP servers, skipped
	// skills) join the prompt so the user sees why something is absent.
	notices, err := o.materializeAgentConfig(ctx, task, sess, profile)
	if err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}
	agentNotices = append(agentNotices, notices...)

	// Seed the prior run's cursor only when the provider session is the same.
	// A new provider session restarts durable sequence numbering, so an old
	// cursor would make every new event look like a replay. The baseline step
	// below still bounds the cursor to the session's current end.
	if ok && prior.ID != task.RunID && prior.ProviderSessionID != "" &&
		prior.ProviderSessionID == r.ProviderSessionID && prior.EventCursor != "" {
		if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
			rr.EventCursor = prior.EventCursor
			return nil
		}); err != nil {
			o.markFailed(ctx, r.ID)
			return fmt.Errorf("orchestrator: seed prior event cursor: %w", err)
		}
		r.EventCursor = prior.EventCursor
	}

	// A fresh actor (new, recreated on fingerprint mismatch, or a resumed actor
	// whose provider session was lost) needs its workspace bootstrapped before
	// the task turn. Repo-less tasks (chat/squad) skip the clone.
	if fresh && task.RepoURL != "" && !r.BootstrapDone {
		// Capture the session's current end before the clone prompt so the
		// bootstrap turn is the only thing drained. Without a baseline the
		// drain would replay (and might consume) an older turn.
		baseline, err := sess.LatestEventID(ctx)
		if err != nil {
			o.markFailed(ctx, r.ID)
			return fmt.Errorf("orchestrator: bootstrap baseline for run %q: %w", r.ID, err)
		}
		if err := o.bootstrap(ctx, sess, task); err != nil {
			o.markFailed(ctx, r.ID)
			return err
		}
		// Consume the clone turn without transcripts. The clone prompt is
		// idempotent, but a turn whose result cannot be observed leaves an
		// unusable workspace, so a failed drain fails the run.
		terminal, err := o.drainBootstrapTurn(ctx, &r, sess, baseline)
		if err != nil {
			if !isRemoteTermination(err) {
				o.markFailed(ctx, r.ID)
			}
			return err
		}
		// The prompt side effect precedes this marker; the idempotent clone
		// command covers a crash before the durable write.
		if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
			rr.BootstrapDone = true
			if terminal != "" {
				rr.EventCursor = terminal
			}
			return nil
		}); err != nil {
			o.markFailed(ctx, r.ID)
			return fmt.Errorf("orchestrator: mark bootstrap done: %w", err)
		}
		r.BootstrapDone = true
		if terminal != "" {
			r.EventCursor = terminal
		}
	}

	// Bound the replay window to the session's current end *before* the task
	// prompt, so the prompt's events are the first ones streamed. This also
	// repairs a stale seeded cursor after a provider session restart.
	latest, err := sess.LatestEventID(ctx)
	if err != nil {
		o.markFailed(ctx, r.ID)
		return fmt.Errorf("orchestrator: event baseline for run %q: %w", r.ID, err)
	}
	if baseline := maxCursor(r.EventCursor, latest); baseline != r.EventCursor {
		if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
			rr.EventCursor = baseline
			return nil
		}); err != nil {
			o.markFailed(ctx, r.ID)
			return fmt.Errorf("orchestrator: persist event baseline: %w", err)
		}
		r.EventCursor = baseline
	}

	// Surfaces act before any turn is submitted; a failure here fails the run early.
	if err := o.onStart(ctx, &r, task); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}

	prompt := o.taskTurnPrompt(profile, task)
	if blocks := o.BuildPromptAttachments(ctx, task); blocks != "" {
		prompt += "\n\n" + blocks
	}
	if len(agentNotices) > 0 {
		prompt += "\n\nMultica runtime notices (these configured items were not made available to this run):\n- " +
			strings.Join(agentNotices, "\n- ")
	}

	if err := o.submitTurn(ctx, &r, sess, prompt); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}

	// The turn has started; streaming and completion are driven by the
	// provider's durable event stream (the submission is not the finish).
	turn := &turnState{Cursor: r.EventCursor}
	if err := o.streamLoop(ctx, &r, sess, turn); err != nil {
		// A remote termination already persisted the terminal status and
		// aborted/suspended or deleted the actor; failing the run again would
		// clobber it and re-report a task Multica has already ended.
		if !isRemoteTermination(err) {
			// The stream deadline and the run context expire together (both
			// derive from RunDeadline), so the failure path usually runs on an
			// expired context. Detach it: the journal mark must still happen.
			// The session close is owned by the deferred close-on-error above.
			tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
			o.markFailed(tctx, r.ID)
			tcancel()
			return err
		}
		return err
	}

	if err := o.finalize(ctx, &r, task, sess, turn); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}
	_ = sess.Close(ctx)
	return nil
}

// ClaimLoop runs the Multica claim loop, executing each claimed task in its own
// goroutine bounded by the configured concurrency semaphore. Handler errors are
// reported here via FailTask (best effort); the claim loop itself only returns
// on cancellation or lost runtime access, after in-flight runs drain. CancelRuns
// releases a drain that would otherwise wait out every wedged run's deadline.
func (o *Orchestrator) ClaimLoop(ctx context.Context) error {
	var wg sync.WaitGroup
	err := o.Multica.ClaimLoop(ctx, func(hctx context.Context, task multicaclient.Task) error {
		// The claim was already acknowledged (StartTask), so shutdown while waiting for a slot releases it rather than leaving it owned but unexecuted.
		select {
		case <-hctx.Done():
			cctx, cancel := context.WithTimeout(context.WithoutCancel(hctx), cursorFlushTimeout)
			defer cancel()
			if err := o.Multica.CancelAck(cctx, task); err != nil {
				_ = o.Multica.FailTask(cctx, task, "runtime shutting down before task start")
			}
			return nil
		case o.sem <- struct{}{}:
		}
		// Both arms can be ready at once during shutdown: winning the slot
		// must not start a run whose claim context is already cancelled (it
		// would execute to its full run deadline on the detached run context).
		// Re-check after acquiring and release the claim exactly like the
		// Done arm above.
		if hctx.Err() != nil {
			<-o.sem
			cctx, cancel := context.WithTimeout(context.WithoutCancel(hctx), cursorFlushTimeout)
			defer cancel()
			if err := o.Multica.CancelAck(cctx, task); err != nil {
				_ = o.Multica.FailTask(cctx, task, "runtime shutting down before task start")
			}
			return nil
		}
		wg.Go(func() {
			// Release the slot and its gauge on every path out of the goroutine.
			defer func() {
				o.incRunsInFlight(-1)
				<-o.sem
			}()
			o.incRunsInFlight(1)
			// Parent on runsCtx, not the claim context: shutdown stops new
			// claims without killing in-flight work, and CancelRuns (the
			// drain-timeout path) can still cut a run wedged past its
			// deadline. The run deadline bounds it otherwise.
			runCtx, cancel := context.WithTimeout(o.runsCtx, o.Cfg.Substrate.RunDeadline)
			defer cancel()
			if err := o.HandleTask(runCtx, task); err != nil && !isRemoteTermination(err) {
				// runCtx expires with the run deadline, so the failure report
				// must use a detached context to reach Multica at all.
				fctx, fcancel := context.WithTimeout(context.WithoutCancel(runCtx), failureTeardownTimeout)
				_ = o.Multica.FailTask(fctx, task, err.Error())
				fcancel()
			}
		})
		// Never return the run error: multicaclient's loop would double-report
		// it via FailTask.
		return nil
	})
	wg.Wait()
	return err
}

// CancelRuns cancels every in-flight run's context. The shutdown path calls it
// when the drain window expires (or right after it, to release a straggler): a
// run wedged in an operation its own deadline cannot interrupt would otherwise
// hold ClaimLoop's wg.Wait — and with it the whole shutdown drain — until the
// pod's grace period expired. The failed run reports itself via the detached,
// bounded FailTask in the run goroutine.
func (o *Orchestrator) CancelRuns() {
	o.cancelRuns()
}

// HeartbeatLoop heartbeats Multica on the configured cadence until ctx is
// canceled. One heartbeat is sent immediately so readiness flips quickly, and
// every success updates LastHeartbeat. Failures are logged (never fatal): the
// next tick retries.
func (o *Orchestrator) HeartbeatLoop(ctx context.Context) {
	interval := o.heartbeatInterval
	if interval <= 0 {
		interval = multicaclient.HeartbeatInterval
	}
	o.sendHeartbeat(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.sendHeartbeat(ctx)
		}
	}
}

// sendHeartbeat performs one heartbeat and records its success. The ack's
// pending model-list request is answered immediately: the server times a
// request out 30s after creation, and the catalog is built from the live
// profile set (cheap, static).
func (o *Orchestrator) sendHeartbeat(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	ack, err := o.Multica.Heartbeat(ctx)
	if err != nil {
		if ctx.Err() == nil {
			o.logger.Warn("heartbeat failed", "error", err)
		}
		return
	}
	if ack.RuntimeGone {
		// Not recorded as a heartbeat success: readiness gates on
		// LastHeartbeat, so a runtime whose server-side row is gone must
		// surface as unhealthy instead of looking alive while receiving no
		// claims. Recovery is re-running setup (which registers and prints a
		// new runtime_id) and rebinding the agents.
		o.logger.Warn("multica reports the runtime row as gone; readiness degraded until setup re-registers this runtime")
		return
	}
	o.lastHeartbeatNanos.Store(time.Now().UnixNano())
	if ack.PendingModelList == nil || ack.PendingModelList.ID == "" {
		return
	}
	runtimeID := o.Multica.RuntimeID()
	if runtimeID == "" {
		return
	}
	models, supported := o.modelCatalog()
	hctx, hcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer hcancel()
	if err := o.Multica.ReportModelList(hctx, runtimeID, ack.PendingModelList.ID, models, supported, ""); err != nil {
		o.logger.Warn("model list report failed", "request", ack.PendingModelList.ID, "error", err)
	}
}

// modelCatalog builds the profile-backed model list the Multica model picker
// renders. One entry per distinct model: the OpenCode model reference the
// bridge sends to the provider (and prefers from the claim's agent.model).
// Duplicate model strings across profiles collapse into one entry and empty
// model strings are skipped, so the picker shows each choice once. The
// default profile is badged Default.
func (o *Orchestrator) modelCatalog() ([]multicaclient.ModelEntry, bool) {
	live := o.Cfg
	if reloaded := o.liveCfg.Load(); reloaded != nil {
		live = *reloaded
	}
	models := make([]multicaclient.ModelEntry, 0, len(live.Profiles))
	index := map[string]int{}
	for _, name := range slices.Sorted(maps.Keys(live.Profiles)) {
		model := live.Profiles[name].Model
		if model == "" {
			continue
		}
		if i, ok := index[model]; ok {
			// A duplicate from the default profile still badges Default.
			if name == live.DefaultProfile {
				models[i].Default = true
			}
			continue
		}
		index[model] = len(models)
		models = append(models, multicaclient.ModelEntry{
			ID:      model,
			Label:   model,
			Default: name == live.DefaultProfile,
		})
	}
	return models, true
}

// modelOffered reports whether the model reference is one of the live
// profiles' models — exactly the set the model catalog reports.
func modelOffered(live config.Config, model string) bool {
	for _, p := range live.Profiles {
		if p.Model == model {
			return true
		}
	}
	return false
}

// LastHeartbeat returns the time of the last successful Multica heartbeat, or
// the zero time when none has succeeded. Readiness uses it.
func (o *Orchestrator) LastHeartbeat() time.Time {
	n := o.lastHeartbeatNanos.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// ReloadConfig atomically swaps the reloadable configuration (profiles,
// bindings and default_profile). Every other field stays as configured at
// startup; live runs keep the profile they resolved with. Concurrent readers
// of resolveProfile are safe.
func (o *Orchestrator) ReloadConfig(cfg config.Config) {
	base := o.Cfg
	if live := o.liveCfg.Load(); live != nil {
		base = *live
	}
	base.Profiles = cfg.Profiles
	base.Bindings = cfg.Bindings
	base.DefaultProfile = cfg.DefaultProfile
	o.liveCfg.Store(&base)
}

// finalize finishes a successful turn. It applies the run kind's Multica
// surface semantics (issue status, chat no-op, squad delegation/evaluation),
// delivers a chat turn's artifacts, reports completion with the turn's final
// text, then moves the run to done and suspends the actor.
//
// The terminal cursor, final text and finalizing status were committed
// atomically when the turn_end was observed (streamLoop), so this is separable:
// reconciliation may finish a durably finalizing run, but it must not
// replay squad delivery once a comment or evaluation was attempted. A surface,
// artifact or completion failure is returned (HandleTask marks the run failed)
// and is never retried automatically.
func (o *Orchestrator) finalize(ctx context.Context, r *journal.Run, task multicaclient.Task, sess provider.Session, turn *turnState) error {
	outcome := Outcome{Success: true, StopReason: "end_turn", FinalText: turn.FinalText}
	if err := o.onFinalize(ctx, r, task, outcome); err != nil {
		return err
	}

	// Delivered artifacts are a chat-only surface (spec §4.2). Upload notices
	// are part of the completion text so the user sees which files are missing.
	output := turn.FinalText
	if r.Kind == journal.RunKindChat {
		delivered, err := o.DeliverArtifacts(ctx, r, task, sess, turn.FinalText, turn.Files)
		if err != nil {
			return err
		}
		output = delivered
	}

	if err := o.Multica.CompleteTask(ctx, task, output); err != nil {
		return fmt.Errorf("orchestrator: complete task %q: %w", r.TaskID, err)
	}

	// The remote outcome is authoritative: Multica has the completion, so a
	// failing done-mark must never cascade into a FailTask for a task that is
	// already complete (at-most-once). Retry the durable write on a detached
	// context; if it still fails, the run stays durably finalizing and the
	// restart reconcile finishes it, while the completion itself is not repeated.
	fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer fcancel()
	var doneErr error
	for i := range 3 {
		if i > 0 && !sleepCtx(fctx, 50*time.Millisecond) {
			break
		}
		doneErr = o.Store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
			rr.Status = statusDone
			return nil
		})
		if doneErr == nil {
			break
		}
	}
	if doneErr != nil {
		o.logger.Warn("mark run done failed after completion", "run", r.ID, "error", doneErr)
	} else {
		r.Status = statusDone
	}
	o.incRunState("done")

	// Housekeeping is best-effort: the run is already done durably, and a
	// suspend failure must not turn a completed run into a failure.
	if r.ActorName != "" {
		_ = o.Substrate.SuspendActor(ctx, r.ActorName, false)
		_ = o.Store.TouchActor(ctx, r.ActorName, time.Now().UTC())
	}
	return nil
}

// resolveProfile returns the profile name, value and binding for an agent,
// honoring explicit bindings and falling back to the default profile. It also
// returns the live configuration view (profiles, bindings and default profile
// swapped over the startup config); the live view feeds template resolution
// and per-run materialization.
func (o *Orchestrator) resolveProfile(agentID string) (string, config.Profile, config.Binding, config.Config, error) {
	live := o.Cfg
	if reloaded := o.liveCfg.Load(); reloaded != nil {
		live = *reloaded
	}
	p, err := live.ProfileFor(agentID)
	if err != nil {
		return "", config.Profile{}, config.Binding{}, live, fmt.Errorf("orchestrator: resolve profile: %w", err)
	}
	name := live.DefaultProfile
	binding := live.Bindings[agentID]
	if binding.Profile != "" {
		name = binding.Profile
	}
	return name, p, binding, live, nil
}

// Nil-safe instrumentation helpers: a deployment without metrics (or a test)
// simply records nothing.
func (o *Orchestrator) incRunState(state string) {
	if o.metrics != nil {
		o.metrics.IncRunState(state)
	}
}

func (o *Orchestrator) incRunsInFlight(delta int) {
	if o.metrics != nil {
		o.metrics.IncRunsInFlight(delta)
	}
}

func (o *Orchestrator) observeClaimToActor(seconds float64) {
	if o.metrics != nil {
		o.metrics.ObserveClaimToActor(seconds)
	}
}

func (o *Orchestrator) observeActorResume(seconds float64) {
	if o.metrics != nil {
		o.metrics.ObserveActorResume(seconds)
	}
}

func (o *Orchestrator) observeSSEEventLag(seconds float64) {
	if o.metrics != nil {
		o.metrics.ObserveSSEEventLag(seconds)
	}
}

func (o *Orchestrator) incTranscriptPostFailure() {
	if o.metrics != nil {
		o.metrics.IncTranscriptPostFailure()
	}
}

func (o *Orchestrator) incReconcile(result string) {
	if o.metrics != nil {
		o.metrics.IncReconcile(result)
	}
}

// bootstrap sends the clone command as the first prompt of a fresh actor. The
// actor workspace is normally empty (R15); the clone places the repository at
// the workspace root so the task turn runs there. The command is idempotent:
// if a crash between the prompt and the durable BootstrapDone marker caused a
// resend against a populated workspace, the fetch/checkout fallback succeeds.
func (o *Orchestrator) bootstrap(ctx context.Context, sess provider.Session, task multicaclient.Task) error {
	var clone string
	if task.Branch != "" {
		clone = fmt.Sprintf(
			"git clone --branch %s %s . || (git -C . fetch origin %s && git -C . checkout %s)",
			task.Branch, task.RepoURL, task.Branch, task.Branch)
	} else {
		clone = fmt.Sprintf("git clone %s . || git -C . fetch origin", task.RepoURL)
	}
	prompt := "Prepare the workspace in /workspace (idempotent):\n\n" + clone + "\n"
	if _, err := sess.SendPrompt(ctx, prompt); err != nil {
		return fmt.Errorf("orchestrator: bootstrap clone: %w", err)
	}
	return nil
}

// failSpec describes one terminal-failure transition so failTerminalRun can
// reproduce each route's exact teardown.
type failSpec struct {
	// guarded skips the write when the run is already terminal; unguarded
	// sites rewrite the status unconditionally.
	guarded bool
	// clearPending nils the in-flight submission marker on the write.
	clearPending bool
	// notice/noticeKey post one error transcript when notice is non-empty.
	notice    string
	noticeKey string
	// failReason reports the task via the PAT when non-empty.
	failReason string
	// suspend selects the actor teardown.
	suspend suspendMode
}

type suspendMode int

const (
	suspendNone  suspendMode = iota
	suspendTouch             // suspend + refresh activity (suspendAndTouch)
	suspendBare              // suspend only, no activity refresh (expireSubmit)
)

// failTerminalRun is the single terminal-failure transition shared by
// markFailed, failReconciledRun, failCrashedRun and expireSubmit: a (guarded)
// status=failed write, then incRunState, the error notice, FailTask and the
// actor suspend, each best-effort per spec. It reports whether the transition
// was written and any journal write error.
func (o *Orchestrator) failTerminalRun(ctx context.Context, r *journal.Run, spec failSpec) (bool, error) {
	transitioned := false
	err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		if spec.guarded && isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = statusFailed
		if spec.clearPending {
			rr.PendingSubmit = nil
		}
		transitioned = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if !transitioned {
		return false, nil
	}
	o.incRunState("failed")
	if spec.notice != "" {
		_ = o.postRunNotice(ctx, r, "error", spec.notice, spec.noticeKey)
	}
	if spec.failReason != "" {
		_ = o.Multica.FailTask(ctx, runTask(r), spec.failReason)
	}
	switch spec.suspend {
	case suspendTouch:
		o.suspendAndTouch(ctx, r)
	case suspendBare:
		if r.ActorName != "" {
			_ = o.Substrate.SuspendActor(ctx, r.ActorName, false)
		}
	}
	return true, nil
}

// markFailed best-effort moves the run to failed. It never clobbers a terminal
// successful status and leaves PendingSubmit intact so reconciliation can still
// see an in-flight submission.
func (o *Orchestrator) markFailed(ctx context.Context, id string) {
	if id == "" {
		return
	}
	// Best-effort: the caller reports its own error via FailTask.
	_, _ = o.failTerminalRun(ctx, &journal.Run{ID: id}, failSpec{guarded: true})
}
