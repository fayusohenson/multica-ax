// Package orchestrator drives Multica runs from claim to completion: it
// journals each run, ensures the AX task and provider session, submits the
// turn with at-most-once semantics, streams provider events as transcripts,
// and finalizes the run. It also owns the claim, heartbeat, TTL and watchdog
// loops and the restart reconciliation.
package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// Run statuses: claimed -> submitting -> streaming -> finalizing -> done,
// with failed and cancelled as the other terminal states.
const (
	statusClaimed    journal.RunStatus = "claimed"
	statusSubmitting journal.RunStatus = "submitting"
	statusStreaming  journal.RunStatus = "streaming"
	statusFinalizing journal.RunStatus = "finalizing"
	statusFailed     journal.RunStatus = "failed"
	statusDone       journal.RunStatus = "done"
	statusCancelled  journal.RunStatus = "cancelled"
)

// workspaceDir is the actor working directory every provider session runs in.
const workspaceDir = "/workspace"

// RunDeadlineFallback is the run deadline applied when AX.RunDeadline is not
// positive.
const RunDeadlineFallback = time.Hour

const (
	defaultMaxConcurrency = 3

	defaultSubmitAttempts = 3
	defaultSubmitInterval = 40 * time.Second
	// defaultSubmitWindow caps both the live ambiguous-submission search and
	// how old a pending submission may be and still be resolved after a restart.
	defaultSubmitWindow = 2 * time.Minute

	defaultCursorFlushInterval = 500 * time.Millisecond
	defaultTranscriptAttempts  = 3
	defaultTranscriptBackoff   = 100 * time.Millisecond

	defaultCancelWait         = 60 * time.Second
	defaultTaskSettleInterval = 500 * time.Millisecond
	// reconcileCancelWait caps the cancel settle wait during the startup sweep
	// so a silent cancelled turn cannot delay serving.
	reconcileCancelWait   = 5 * time.Second
	defaultTTLInterval    = time.Hour
	reconcileExpiredGrace = time.Minute

	defaultAttachAttempts = 3
	defaultAttachBackoff  = time.Second
	// defaultNewTaskStartWindow covers a cold worker pulling a large actor image on a new task's first boot.
	defaultNewTaskStartWindow = 5 * time.Minute
	// defaultStreamReconnectWindow bounds how long a run re-opens a lost event
	// stream, e.g. while Substrate re-places its actor after a worker loss.
	defaultStreamReconnectWindow = 5 * time.Minute
	// defaultAgentServerGrace is how long the router may report a running
	// task's agent server unreachable before it is presumed exited.
	// shortcut: a router-to-worker or control-plane outage this long also
	// reads as an exit; tell them apart if Substrate ever reports it.
	defaultAgentServerGrace = time.Minute
	// defaultResumeRetryBudget bounds waiting for room in a full worker pool.
	defaultResumeRetryBudget = time.Minute
	// defaultRecoveredTurnWait bounds the WaitIdle probe that decides whether a
	// recovered turn already settled or is still running.
	defaultRecoveredTurnWait = 5 * time.Second

	// failureTeardownTimeout bounds teardown on a detached context: the run
	// deadline and the failure usually expire together.
	failureTeardownTimeout = 30 * time.Second
)

// Metrics is the orchestrator's optional instrumentation sink.
type Metrics interface {
	IncRunState(state string)
	IncRunsInFlight(delta int)
	ObserveClaimToActor(seconds float64)
	ObserveActorResume(seconds float64)
	ObserveSSEEventLag(seconds float64)
	IncTranscriptPostFailure()
	IncReconcile(result string)
}

type nopMetrics struct{}

func (nopMetrics) IncRunState(string)          {}
func (nopMetrics) IncRunsInFlight(int)         {}
func (nopMetrics) ObserveClaimToActor(float64) {}
func (nopMetrics) ObserveActorResume(float64)  {}
func (nopMetrics) ObserveSSEEventLag(float64)  {}
func (nopMetrics) IncTranscriptPostFailure()   {}
func (nopMetrics) IncReconcile(string)         {}

// Deps is the set of collaborators the orchestrator needs.
type Deps struct {
	Store       journal.Store
	Multica     multicaclient.Client
	AX          ax.Client
	Credentials kube.Credentials
	// ProviderFor builds the provider for one profile, talking to the named
	// task's agent server through the router.
	ProviderFor func(profile, taskName string) (provider.Provider, error)
	Cfg         config.Config
	// Metrics is optional; nil disables instrumentation.
	Metrics Metrics
	// Logger is optional; nil discards.
	Logger *slog.Logger
}

// Orchestrator implements the claim -> completion pipeline.
type Orchestrator struct {
	store       journal.Store
	multica     multicaclient.Client
	ax          ax.Client
	credentials kube.Credentials
	providerFor func(profile, taskName string) (provider.Provider, error)
	// cfg is the startup configuration; liveCfg overlays the reloadable part.
	cfg     config.Config
	liveCfg atomic.Pointer[config.Config]
	metrics Metrics
	logger  *slog.Logger

	taskLocks taskLocks
	// sem bounds concurrent runs.
	sem chan struct{}
	// runsCtx parents every run; it is detached from the claim context so a
	// claim-loop exit does not kill in-flight work, but CancelRuns can cut it.
	runsCtx    context.Context
	cancelRuns context.CancelFunc

	multicaEgressHost string
	multicaEgressPort int32
	// runtimeKey scopes task names to this bridge's registered runtime.
	runtimeKey         string
	lastHeartbeatNanos atomic.Int64

	// gatewaysEnsured maps a task name to the hash of the rules its gateway
	// was last ensured with by this process.
	gatewaysMu      sync.Mutex
	gatewaysEnsured map[string]string

	// Cadences and budgets; tests shorten them.
	submitAttempts      int
	submitInterval      time.Duration
	submitWindow        time.Duration
	cursorFlushInterval time.Duration
	transcriptAttempts  int
	transcriptBackoff   time.Duration
	heartbeatInterval   time.Duration
	cancelWait          time.Duration
	taskStatusInterval  time.Duration
	ttlInterval         time.Duration
	taskSettleInterval  time.Duration
	resumeRetryBudget   time.Duration
	attachAttempts      int
	attachBackoff       time.Duration
	newTaskStartWindow  time.Duration
	streamReconnect     time.Duration
	agentServerGrace    time.Duration
	recoveredTurnWait   time.Duration
	idleWatch           time.Duration
	wedgedInterval      time.Duration
	wedgedGrace         time.Duration
}

// taskLocks is a keyed lock set serializing runs per task name, so runs that
// map to one entity-named task never share a provider session. Acquisition
// honors the waiter's context, and an entry is pruned once it is neither held
// nor awaited.
type taskLocks struct {
	mu    sync.Mutex
	locks map[string]*taskLock
}

// taskLock is one task's slot. waiters is updated under taskLocks.mu before
// parking, so release prunes the entry only when nobody can still reference it.
type taskLock struct {
	ch      chan struct{}
	waiters int
}

// lock waits for name's slot or for ctx to expire and returns the unlock func.
func (a *taskLocks) lock(ctx context.Context, name string) (func(), error) {
	a.mu.Lock()
	if a.locks == nil {
		a.locks = make(map[string]*taskLock)
	}
	l, ok := a.locks[name]
	if !ok {
		l = &taskLock{ch: make(chan struct{}, 1)}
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
		if l.waiters == 0 && len(l.ch) == 0 {
			delete(a.locks, name)
		}
		a.mu.Unlock()
		return nil, ctx.Err()
	}
}

// tryLock takes name's slot only if it is free and returns the unlock func.
func (a *taskLocks) tryLock(name string) (func(), bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.locks == nil {
		a.locks = make(map[string]*taskLock)
	}
	l, ok := a.locks[name]
	if !ok {
		l = &taskLock{ch: make(chan struct{}, 1)}
		a.locks[name] = l
	}
	select {
	case l.ch <- struct{}{}:
		return func() { a.release(name, l) }, true
	default:
		return nil, false
	}
}

func (a *taskLocks) release(name string, l *taskLock) {
	a.mu.Lock()
	defer a.mu.Unlock()
	<-l.ch
	if l.waiters == 0 {
		delete(a.locks, name)
	}
}

// New builds an Orchestrator with the default cadences.
func New(d Deps) *Orchestrator {
	multicaHost, multicaHostReason := config.MulticaEgressHost(d.Cfg.Multica.ServerURL)
	o := &Orchestrator{
		store:               d.Store,
		multica:             d.Multica,
		ax:                  d.AX,
		credentials:         d.Credentials,
		providerFor:         d.ProviderFor,
		cfg:                 d.Cfg,
		metrics:             d.Metrics,
		logger:              d.Logger,
		multicaEgressHost:   multicaHost,
		multicaEgressPort:   config.MulticaEgressPort(d.Cfg.Multica.ServerURL),
		runtimeKey:          ax.RuntimeKey(d.Cfg.Multica.WorkspaceID, d.Cfg.Multica.BridgeName, d.Cfg.Multica.Provider),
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
		taskSettleInterval:  defaultTaskSettleInterval,
		resumeRetryBudget:   defaultResumeRetryBudget,
		attachAttempts:      defaultAttachAttempts,
		attachBackoff:       defaultAttachBackoff,
		newTaskStartWindow:  defaultNewTaskStartWindow,
		streamReconnect:     defaultStreamReconnectWindow,
		agentServerGrace:    defaultAgentServerGrace,
		recoveredTurnWait:   defaultRecoveredTurnWait,
		idleWatch:           defaultIdleWatchThreshold,
		wedgedInterval:      defaultWedgedInterval,
		wedgedGrace:         defaultWedgedRunGrace,
	}
	o.runsCtx, o.cancelRuns = context.WithCancel(context.Background())
	if o.cfg.AX.RunDeadline <= 0 {
		o.cfg.AX.RunDeadline = RunDeadlineFallback
	}
	if o.metrics == nil {
		o.metrics = nopMetrics{}
	}
	if o.logger == nil {
		o.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.multicaEgressHost == "" {
		o.logger.Warn("multica server_url host cannot be a gateway rule; no Multica egress rule will be created",
			"reason", multicaHostReason)
	}
	concurrency := o.cfg.Multica.MaxConcurrency
	if concurrency < 1 {
		concurrency = defaultMaxConcurrency
	}
	o.sem = make(chan struct{}, concurrency)
	return o
}

// liveConfig returns the startup config with the reloaded overlay applied.
func (o *Orchestrator) liveConfig() config.Config {
	if live := o.liveCfg.Load(); live != nil {
		return *live
	}
	return o.cfg
}

// sessionOpts builds the provider session options for a profile. A non-empty
// model (the claim's agent.model) overrides the profile's model.
func sessionOpts(p config.Profile, model string) provider.SessionOpts {
	if strings.TrimSpace(model) == "" {
		model = p.Model
	}
	return provider.SessionOpts{
		Model:   p.HarnessModel(model),
		Agents:  slices.Clone(p.Agents),
		Workdir: workspaceDir,
	}
}

// HandleTask executes one claimed task: journal the run, ensure the AX task
// and provider session, bootstrap a fresh workspace, submit the turn, stream
// it and finalize. Any error after the run is journaled marks it failed and is
// returned for ClaimLoop to report. Runs mapping to the same task are
// serialized for the whole call.
func (o *Orchestrator) HandleTask(ctx context.Context, task multicaclient.Task) (err error) {
	claimStart := time.Now()

	// Everything up to CreateRun is validation and derivation with no durable
	// side effects, so bad server data fails the claim cleanly.
	profileName, profile, binding, live, err := o.resolveProfile(task.AgentID)
	if err != nil {
		return err
	}
	taskName, _, err := taskNameFor(o.runtimeKey, task)
	if err != nil {
		return err
	}
	if err := validateRepoURL(task.RepoURL); err != nil {
		return err
	}
	// A derivation error must fail the claim: an under-derived rule set would
	// silently deny-all (or over-allow) the task.
	rules, err := o.deriveGatewayRules(ctx, taskName, profileName, profile, binding, task.AgentID)
	if err != nil {
		return err
	}
	shape, envWarnings, err := taskShapeFor(live, profileName, rules)
	if err != nil {
		return err
	}

	agentNotices := slices.Clone(envWarnings)
	// Only models the runtime offers for this profile's harness may reach the
	// provider; anything else falls back to the profile's model with a notice.
	if task.AgentModel != "" && !modelOffered(live, profile, task.AgentModel) {
		o.logger.Warn("claim requests an unlisted model; using the profile's model",
			"task", task.TaskID, "model", task.AgentModel)
		agentNotices = append(agentNotices, fmt.Sprintf("model %q is not offered by this runtime; the profile's model is used", task.AgentModel))
		task.AgentModel = ""
	}

	// Hydrate before journaling so the issue revision marker is durable.
	if task.Kind == journal.RunKindIssue {
		hydrated, err := o.multica.HydrateIssue(ctx, task)
		if err != nil {
			return fmt.Errorf("orchestrator: hydrate issue for task %q: %w", task.TaskID, err)
		}
		task = hydrated
	}

	// AgentMCPConfig may carry credential headers inside an opaque blob that
	// SanitizePayload cannot see, and no recovery path needs it.
	payloadTask := task
	payloadTask.AgentMCPConfig = nil
	payload, err := json.Marshal(payloadTask)
	if err != nil {
		return fmt.Errorf("orchestrator: marshal task payload: %w", err)
	}

	currentFP := runFingerprint(profileName, profile, live, shape, rules, task.RepoURL)
	unlockTask, err := o.taskLocks.lock(ctx, taskName)
	if err != nil {
		return fmt.Errorf("orchestrator: wait for task %q: %w", taskName, err)
	}
	defer unlockTask()
	// The fingerprint and session are journaled only once the task is ready
	// (ensureTask). Until then they come from the task's previous ready run;
	// with none they stay empty, so an unjournaled task is recreated rather
	// than trusted. Multica decides resumption: the session is kept only when
	// the claim names it, otherwise the run starts a new conversation in the
	// same workspace.
	r := journal.Run{
		ID:            task.RunID,
		TaskID:        task.TaskID,
		Kind:          journal.RunKind(task.Kind),
		WorkspaceID:   task.WorkspaceID,
		AgentID:       task.AgentID,
		Profile:       profileName,
		ActorName:     taskName,
		IssueRevision: task.IssueRevision,
		Payload:       journal.SanitizePayload(payload),
		Deadline:      time.Now().UTC().Add(o.cfg.AX.RunDeadline),
		Status:        statusClaimed,
	}
	prior, ok, err := o.store.LatestReadyRunByActor(ctx, taskName)
	if err != nil {
		return fmt.Errorf("orchestrator: latest run for task %q: %w", taskName, err)
	}
	hasPrior := ok && prior.ID != task.RunID
	if hasPrior {
		r.Fingerprint = prior.Fingerprint
		// shortcut: only the latest session resumes; a rerun naming an older journaled one starts fresh, look it up by ID if reruns need it.
		if task.PriorSessionID != "" && task.PriorSessionID == prior.ProviderSessionID {
			r.ProviderSessionID = prior.ProviderSessionID
		}
	}

	if err := o.store.CreateRun(ctx, r); err != nil {
		return fmt.Errorf("orchestrator: create run %q: %w", r.ID, err)
	}

	// A failed run must not leave its task WORKING until the TTL sweep, so the
	// suspend covers every failure after the task may have been resumed.
	// Remote terminations own their teardown.
	defer func() {
		if err == nil || isRemoteTermination(err) {
			return
		}
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
		defer scancel()
		_, _ = o.ax.SuspendTask(sctx, o.axAtespace(), r.ActorName)
	}()

	sess, fresh, err := o.ensureTask(ctx, &r, task, profile, shape, rules, currentFP)
	o.metrics.ObserveClaimToActor(time.Since(claimStart).Seconds())
	if err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}
	defer func() {
		if err != nil {
			_ = sess.Close(context.WithoutCancel(ctx))
		}
	}()
	// Pinned now so a failed or cancelled run still leaves Multica's resume
	// pointer on this session; completion reports it again.
	task.SessionID = r.ProviderSessionID
	if err := o.multica.PinTaskSession(ctx, task); err != nil {
		o.logger.Warn("pin provider session in Multica failed; the next claim may start a new conversation",
			"run", r.ID, "error", err)
	}

	if err := o.rotateTaskToken(ctx, r.ActorName, task); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
		defer cancel()
		_ = o.clearTaskToken(cctx, r.ActorName)
	}()

	// Materialized every run: the agent's skills and MCP servers may have
	// changed, and stale ones must not survive into this turn.
	notices, err := o.materializeAgentConfig(ctx, task, sess, profile)
	if err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}
	agentNotices = append(agentNotices, notices...)

	// A quick-create run only files an issue, so it skips the clone.
	if fresh && task.RepoURL != "" && !r.BootstrapDone && r.Kind != journal.RunKindQuickCreate {
		if err := o.bootstrapWorkspace(ctx, &r, sess, task); err != nil {
			if !isRemoteTermination(err) {
				o.markFailed(ctx, r.ID)
			}
			return err
		}
	}

	// Bound the replay window to the session's current end before the task
	// prompt, so the prompt's events are the first ones streamed.
	latest, err := sess.LatestEventID(ctx)
	if err != nil {
		o.markFailed(ctx, r.ID)
		return fmt.Errorf("orchestrator: event baseline for run %q: %w", r.ID, err)
	}
	if baseline := maxCursor(r.EventCursor, latest); baseline != r.EventCursor {
		if err := o.setEventCursor(ctx, &r, baseline); err != nil {
			o.markFailed(ctx, r.ID)
			return fmt.Errorf("orchestrator: persist event baseline: %w", err)
		}
	}

	if err := o.onStart(ctx, &r, task); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}

	if err := o.submitTurn(ctx, &r, sess, o.fullTurnPrompt(ctx, profile, task, agentNotices)); err != nil {
		o.markFailed(ctx, r.ID)
		return err
	}

	turn := &turnState{Cursor: r.EventCursor}
	if err := o.streamLoop(ctx, &r, sess, turn); err != nil {
		// A remote termination already persisted its terminal status.
		if !isRemoteTermination(err) {
			o.markFailed(ctx, r.ID)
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

// fullTurnPrompt is the task prompt plus its attachment blocks and the
// runtime notices about configured items the run does not get.
func (o *Orchestrator) fullTurnPrompt(ctx context.Context, profile config.Profile, task multicaclient.Task, notices []string) string {
	prompt := o.taskTurnPrompt(profile, task)
	if blocks := o.buildPromptAttachments(ctx, task); blocks != "" {
		prompt += "\n\n" + blocks
	}
	if len(notices) > 0 {
		prompt += "\n\nMultica runtime notices (these configured items were not made available to this run):\n- " +
			strings.Join(notices, "\n- ")
	}
	return prompt
}

// setEventCursor durably moves the run's event cursor.
func (o *Orchestrator) setEventCursor(ctx context.Context, r *journal.Run, cursor string) error {
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.EventCursor = cursor
		return nil
	}); err != nil {
		return err
	}
	r.EventCursor = cursor
	return nil
}

// bootstrapWorkspace clones the repository into a fresh workspace and drains
// the clone turn without transcripts. The clone command is idempotent, which
// covers a crash between the prompt and the durable BootstrapDone marker.
func (o *Orchestrator) bootstrapWorkspace(ctx context.Context, r *journal.Run, sess provider.Session, task multicaclient.Task) error {
	// Baseline first so only the clone turn is drained.
	baseline, err := sess.LatestEventID(ctx)
	if err != nil {
		return fmt.Errorf("orchestrator: bootstrap baseline for run %q: %w", r.ID, err)
	}
	if err := o.bootstrap(ctx, sess, task); err != nil {
		return err
	}
	terminal, err := o.drainBootstrapTurn(ctx, r, sess, baseline)
	if err != nil {
		return err
	}
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.BootstrapDone = true
		if terminal != "" {
			rr.EventCursor = terminal
		}
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: mark bootstrap done for run %q: %w", r.ID, err)
	}
	r.BootstrapDone = true
	if terminal != "" {
		r.EventCursor = terminal
	}
	return nil
}

// ClaimLoop runs the Multica claim loop, executing each task in its own
// goroutine under the concurrency semaphore. Run errors are reported via
// FailTask here. It returns on cancellation or lost runtime access, after
// in-flight runs drain.
func (o *Orchestrator) ClaimLoop(ctx context.Context) error {
	var wg sync.WaitGroup
	err := o.multica.ClaimLoop(ctx, func(hctx context.Context, task multicaclient.Task) error {
		select {
		case <-hctx.Done():
			o.releaseClaim(hctx, task)
			return nil
		case o.sem <- struct{}{}:
		}
		// Both select arms can be ready during shutdown; never start a run
		// whose claim context is already cancelled.
		if hctx.Err() != nil {
			<-o.sem
			o.releaseClaim(hctx, task)
			return nil
		}
		wg.Go(func() {
			o.metrics.IncRunsInFlight(1)
			defer func() {
				o.metrics.IncRunsInFlight(-1)
				<-o.sem
			}()
			runCtx, cancel := context.WithTimeout(o.runsCtx, o.cfg.AX.RunDeadline)
			defer cancel()
			if err := o.HandleTask(runCtx, task); err != nil && !isRemoteTermination(err) {
				fctx, fcancel := context.WithTimeout(context.WithoutCancel(runCtx), failureTeardownTimeout)
				// The journaled session keeps Multica's resume pointer even if the pin failed.
				if r, rerr := o.store.Run(fctx, task.RunID); rerr == nil {
					task.SessionID = r.ProviderSessionID
				}
				_ = o.multica.FailTask(fctx, task, err.Error())
				fcancel()
			}
		})
		// The client's loop would report a returned error a second time.
		return nil
	})
	wg.Wait()
	return err
}

// releaseClaim hands an acknowledged but never-started claim back to Multica
// during shutdown.
func (o *Orchestrator) releaseClaim(ctx context.Context, task multicaclient.Task) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer cancel()
	if err := o.multica.CancelAck(cctx, task); err != nil {
		_ = o.multica.FailTask(cctx, task, "runtime shutting down before task start")
	}
}

// CancelRuns cancels every in-flight run's context. Shutdown calls it when the
// drain window expires so a run wedged past its deadline cannot hold the drain.
func (o *Orchestrator) CancelRuns() {
	o.cancelRuns()
}

// HeartbeatLoop heartbeats Multica immediately and then on the configured
// cadence until ctx is cancelled. Failures are logged and retried next tick.
func (o *Orchestrator) HeartbeatLoop(ctx context.Context) {
	o.sendHeartbeat(ctx)
	ticker := time.NewTicker(o.heartbeatInterval)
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

// sendHeartbeat performs one heartbeat and answers a pending model-list
// request right away: the server expires such requests 30s after creation.
func (o *Orchestrator) sendHeartbeat(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	ack, err := o.multica.Heartbeat(ctx)
	if err != nil {
		if ctx.Err() == nil {
			o.logger.Warn("heartbeat failed", "error", err)
		}
		return
	}
	if ack.RuntimeGone {
		// Not a success: readiness gates on LastHeartbeat, and a runtime whose
		// server-side row was deleted receives no claims until setup re-registers it.
		o.logger.Warn("multica reports the runtime row as gone; readiness degraded until setup re-registers this runtime")
		return
	}
	o.lastHeartbeatNanos.Store(time.Now().UnixNano())
	if ack.PendingModelList == nil || ack.PendingModelList.ID == "" {
		return
	}
	runtimeID := o.multica.RuntimeID()
	if runtimeID == "" {
		return
	}
	hctx, hcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer hcancel()
	if err := o.multica.ReportModelList(hctx, runtimeID, ack.PendingModelList.ID, o.modelCatalog(), true, ""); err != nil {
		o.logger.Warn("model list report failed", "request", ack.PendingModelList.ID, "error", err)
	}
}

// modelCatalog lists each distinct non-empty profile model once, badging the
// default profile's model as Default.
func (o *Orchestrator) modelCatalog() []multicaclient.ModelEntry {
	live := o.liveConfig()
	models := make([]multicaclient.ModelEntry, 0, len(live.Profiles))
	index := map[string]int{}
	for _, name := range slices.Sorted(maps.Keys(live.Profiles)) {
		model := live.Profiles[name].Model
		if model == "" {
			continue
		}
		isDefault := name == live.DefaultProfile
		if i, ok := index[model]; ok {
			models[i].Default = models[i].Default || isDefault
			continue
		}
		index[model] = len(models)
		models = append(models, multicaclient.ModelEntry{ID: model, Label: model, Default: isDefault})
	}
	return models
}

// modelOffered reports whether a profile with the same harness as p offers
// model. The task bakes in one harness, and a non-OpenCode harness also bakes
// in one model host, so a model from a profile that differs in either could not
// be routed. OpenCode tasks carry every OpenCode profile's gateway config, so
// for them any OpenCode profile's model is reachable.
func modelOffered(live config.Config, p config.Profile, model string) bool {
	harness := harnessOf(p)
	for _, other := range live.Profiles {
		if other.Model != model || harnessOf(other) != harness {
			continue
		}
		if harness == config.HarnessOpenCode || other.ModelHost() == p.ModelHost() {
			return true
		}
	}
	return false
}

// harnessOf is the profile's harness; loaded profiles are normalized, but one
// built in code may leave it empty, which means OpenCode.
func harnessOf(p config.Profile) string {
	if p.Harness == "" {
		return config.HarnessOpenCode
	}
	return p.Harness
}

// LastHeartbeat returns the time of the last successful heartbeat, or the zero
// time when none has succeeded.
func (o *Orchestrator) LastHeartbeat() time.Time {
	n := o.lastHeartbeatNanos.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// ReloadConfig atomically swaps the reloadable configuration: profiles,
// bindings and default_profile. In-flight runs keep the profile they resolved.
func (o *Orchestrator) ReloadConfig(cfg config.Config) {
	next := o.liveConfig()
	next.Profiles = cfg.Profiles
	next.Bindings = cfg.Bindings
	next.DefaultProfile = cfg.DefaultProfile
	o.liveCfg.Store(&next)
}

// finalize finishes a successful turn: surface semantics, chat artifact
// delivery, CompleteTask, the done mark and the task suspend. The outcome was
// committed durably when turn_end was observed, so reconciliation can finish a
// finalizing run without replaying non-idempotent surface writes.
func (o *Orchestrator) finalize(ctx context.Context, r *journal.Run, task multicaclient.Task, sess provider.Session, turn *turnState) error {
	if err := o.onFinalize(ctx, r, task, turn.FinalText); err != nil {
		return err
	}

	output := turn.FinalText
	if r.Kind == journal.RunKindChat {
		delivered, err := o.deliverArtifacts(ctx, r, task, sess, turn.FinalText, turn.Files)
		if err != nil {
			return err
		}
		output = delivered
	}

	if err := o.multica.CompleteTask(ctx, task, output); err != nil {
		return fmt.Errorf("orchestrator: complete task %q: %w", r.TaskID, err)
	}

	// Multica already has the completion, so a failing done mark must never
	// turn into a FailTask. If retries fail the run stays finalizing and the
	// restart reconcile finishes it.
	fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer fcancel()
	var doneErr error
	for i := range 3 {
		if i > 0 && !sleepCtx(fctx, 50*time.Millisecond) {
			break
		}
		doneErr = o.store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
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
	o.metrics.IncRunState("done")

	if r.ActorName != "" {
		_, _ = o.ax.SuspendTask(ctx, o.axAtespace(), r.ActorName)
		_ = o.store.TouchActor(ctx, r.ActorName, time.Now().UTC())
	}
	return nil
}

// resolveProfile returns the profile name, profile and binding for an agent
// from the live configuration, plus that configuration.
func (o *Orchestrator) resolveProfile(agentID string) (string, config.Profile, config.Binding, config.Config, error) {
	live := o.liveConfig()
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

// bootstrap sends the idempotent clone command as a fresh workspace's first
// prompt.
func (o *Orchestrator) bootstrap(ctx context.Context, sess provider.Session, task multicaclient.Task) error {
	prompt := "Prepare the workspace in /workspace by running this (idempotent):\n\n" + bootstrapScript(task.RepoURL)
	if _, err := sess.SendPrompt(ctx, prompt); err != nil {
		return fmt.Errorf("orchestrator: bootstrap clone: %w", err)
	}
	return nil
}

// bootstrapScript clones repoURL into the working directory, which already
// holds the skills materializeAgentConfig wrote: git clone refuses a
// non-empty directory, so it clones into a temporary directory, git-excludes
// those skills (and the temporary directories) so agents do not
// commit them, checks out into the workspace and moves .git in last, so .git
// means the bootstrap completed. A rerun only fetches; a rerun after a dead
// attempt removes its temporary directory and starts over.
func bootstrapScript(repoURL string) string {
	return "if [ ! -d .git ]; then rm -rf .clone.* && d=$(mktemp -d \"$PWD/.clone.XXXXXX\")" +
		" && git clone -q --no-checkout " + shellQuote(repoURL) + ` "$d" && mkdir -p "$d/.git/info"` +
		` && printf '%s\n' '/` + skillsDirPrefix + `*/' '/.clone.*/' >> "$d/.git/info/exclude"` +
		` && git --git-dir="$d/.git" --work-tree=. reset -q --hard && mv "$d/.git" . && rm -rf "$d"` +
		"; else git fetch -q origin; fi\n"
}

// shellQuote single-quotes s for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// failSpec describes one terminal-failure transition for failTerminalRun.
type failSpec struct {
	// guarded skips the write when the run is already terminal.
	guarded bool
	// clearPending drops the in-flight submission marker.
	clearPending bool
	// notice, when set, is posted as an error transcript keyed by noticeKey.
	notice    string
	noticeKey string
	// failReason, when set, is reported via FailTask.
	failReason string
	// suspend suspends the task and refreshes its activity row.
	suspend bool
}

// failTerminalRun writes status=failed and then applies the spec's best-effort
// teardown. It reports whether the transition was written.
func (o *Orchestrator) failTerminalRun(ctx context.Context, r *journal.Run, spec failSpec) (bool, error) {
	transitioned := false
	err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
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
	if err != nil || !transitioned {
		return false, err
	}
	o.metrics.IncRunState("failed")
	if spec.notice != "" {
		_ = o.postRunNotice(ctx, r, "error", spec.notice, spec.noticeKey)
	}
	if spec.failReason != "" {
		_ = o.multica.FailTask(ctx, runTask(r), spec.failReason)
	}
	if spec.suspend {
		o.suspendAndTouch(ctx, r)
	}
	return true, nil
}

// markFailed best-effort moves the run to failed without clobbering a terminal
// status. PendingSubmit is kept so reconciliation still sees an in-flight
// submission; the caller reports the error itself. The write runs on a
// detached context: the failure is often the run deadline itself, and a run
// left non-terminal would be failed again by the restart reconcile.
func (o *Orchestrator) markFailed(ctx context.Context, id string) {
	if id == "" {
		return
	}
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
	defer cancel()
	_, _ = o.failTerminalRun(fctx, &journal.Run{ID: id}, failSpec{guarded: true})
}
