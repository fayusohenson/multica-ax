// Package orchestrator drives Multica runs from claim to completion: it
// journals each run, ensures the AX task and provider session, submits the
// turn with at-most-once semantics, streams provider events as transcripts,
// and finalizes the run. It also owns the claim, heartbeat, TTL and watchdog
// loops and the restart reconciliation.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/gateway"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/prompt"
)

const (
	// An ambiguous prompt send is resent this often, this far apart.
	defaultSubmitAttempts = 3
	defaultSubmitInterval = 10 * time.Second

	defaultCursorFlushInterval = 500 * time.Millisecond
	defaultTranscriptAttempts  = 3
	defaultTranscriptBackoff   = 100 * time.Millisecond

	defaultTaskSettleInterval = 500 * time.Millisecond
	// defaultCancelWait bounds the startup sweep's wait for a cancelled turn to
	// settle, so a silent one cannot delay serving.
	defaultCancelWait     = 5 * time.Second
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

// Deps are the Orchestrator's collaborators.
type Deps struct {
	Store       journal.Store
	Multica     multicaclient.Client
	AX          ax.Client
	Credentials kube.Credentials
	// AgentFor reaches the named task's agent server through the router.
	AgentFor func(taskName string) (Agent, error)
	Cfg      config.Config
	// Models is optional; nil offers only static models lists.
	Models ModelCatalog
	// Metrics is optional; nil disables instrumentation.
	Metrics Metrics
	// Logger is optional; nil discards.
	Logger *slog.Logger
}

// Orchestrator runs each claimed Multica task as a turn on an AX task.
type Orchestrator struct {
	store       journal.Store
	multica     multicaclient.Client
	ax          ax.Client
	credentials kube.Credentials
	agentFor    func(taskName string) (Agent, error)
	models      ModelCatalog
	// cfg is the startup configuration; liveCfg overlays the reloadable part.
	cfg     config.Config
	liveCfg atomic.Pointer[config.Config]
	metrics Metrics
	logger  *slog.Logger

	taskLocks taskLocks
	sem       chan struct{}
	// runsCtx parents every run; it is detached from the claim context so a
	// claim-loop exit does not kill in-flight work, but CancelRuns can cut it.
	runsCtx    context.Context
	cancelRuns context.CancelFunc

	// runtimeKey scopes task names to this bridge's registered runtime.
	runtimeKey         string
	lastHeartbeatNanos atomic.Int64

	// gatewaysEnsured maps a task name to the hash of the rules its gateway
	// was last ensured with by this process.
	gatewaysMu      sync.Mutex
	gatewaysEnsured map[string]string

	// supplements maps a polling task's ID to its supplement queue.
	supplementsMu sync.Mutex
	supplements   map[string]*supplementQueue

	tunables
}

// tunables are the cadences and budgets tests shorten.
type tunables struct {
	submitAttempts      int
	submitInterval      time.Duration
	cursorFlushInterval time.Duration
	transcriptAttempts  int
	transcriptBackoff   time.Duration
	heartbeatInterval   time.Duration
	cancelWait          time.Duration
	taskStatusInterval  time.Duration
	supplementInterval  time.Duration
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
	wedgedGrace         time.Duration
}

// New builds an Orchestrator with the default cadences.
func New(d Deps) *Orchestrator {
	multicaHost, multicaHostReason := config.MulticaEgressHost(d.Cfg.Multica.ServerURL)
	o := &Orchestrator{
		store:       d.Store,
		multica:     d.Multica,
		ax:          d.AX,
		credentials: d.Credentials,
		agentFor:    d.AgentFor,
		models:      d.Models,
		cfg:         d.Cfg,
		metrics:     d.Metrics,
		logger:      d.Logger,
		runtimeKey:  identity.RuntimeKey(d.Cfg.Multica.WorkspaceID, d.Cfg.Multica.BridgeName),
		tunables: tunables{
			submitAttempts:      defaultSubmitAttempts,
			submitInterval:      defaultSubmitInterval,
			cursorFlushInterval: defaultCursorFlushInterval,
			transcriptAttempts:  defaultTranscriptAttempts,
			transcriptBackoff:   defaultTranscriptBackoff,
			heartbeatInterval:   multicaclient.HeartbeatInterval,
			cancelWait:          defaultCancelWait,
			taskStatusInterval:  defaultStatusPollInterval,
			supplementInterval:  defaultSupplementPollInterval,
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
			wedgedGrace:         defaultWedgedRunGrace,
		},
	}
	o.runsCtx, o.cancelRuns = context.WithCancel(context.Background())
	if o.metrics == nil {
		o.metrics = nopMetrics{}
	}
	if o.logger == nil {
		o.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if multicaHost == "" {
		o.logger.Warn("multica server_url host cannot be a gateway rule; no Multica egress rule will be created",
			"reason", multicaHostReason)
	}
	o.sem = make(chan struct{}, o.cfg.Multica.MaxConcurrency)
	return o
}

func (o *Orchestrator) liveConfig() config.Config {
	if live := o.liveCfg.Load(); live != nil {
		return *live
	}
	return o.cfg
}

func sessionRequest(rs runSpec) agentapi.CreateSessionRequest {
	var req agentapi.CreateSessionRequest
	if len(rs.profile.Agents) > 0 {
		req.Agent = rs.profile.Agents[0]
	}
	return req
}

// planRun derives what a claim needs before anything is journaled: the AX
// task name and spec, the run spec and the agent notices so far. It filters
// task.Repos.
func (o *Orchestrator) planRun(ctx context.Context, task *multicaclient.Task) (taskName string, spec taskSpec, rs runSpec, notices []string, err error) {
	profileName, harness, profile, live, err := o.resolveProfile(task.RuntimeID)
	if err != nil {
		return "", taskSpec{}, runSpec{}, nil, err
	}
	taskName, _, err = TaskNameFor(o.runtimeKey, harness, *task)
	if err != nil {
		return "", taskSpec{}, runSpec{}, nil, err
	}
	repos, repoNotices, err := usableRepos(task.Repos)
	if err != nil {
		return "", taskSpec{}, runSpec{}, nil, err
	}
	task.Repos = repos
	spec, err = o.taskSpecFor(ctx, live, taskName, profileName, harness, task.AgentID, task.Repos)
	if err != nil {
		return "", taskSpec{}, runSpec{}, nil, err
	}

	notices = slices.Clone(repoNotices)
	// Only models the runtime offers may reach the agent; anything else falls
	// back to the default model with a notice.
	model, modelNotice, err := o.resolveRunModel(ctx, live, profileName, harness, task.AgentModel)
	if err != nil {
		return "", taskSpec{}, runSpec{}, nil, err
	}
	if modelNotice != "" {
		o.logger.Warn("claim requests a model the runtime does not offer; using the default model",
			"task", task.TaskID, "model", task.AgentModel, "default", model.String())
		notices = append(notices, modelNotice)
	}
	rs = runSpec{profileName: profileName, profile: profile, harness: harness, model: model, gw: spec.gw}
	return taskName, spec, rs, notices, nil
}

// HandleTask executes one claimed task: journal the run, ensure the AX task
// and session, bootstrap a fresh workspace, submit the turn, stream it and
// finalize. Any error after the run is journaled fails it, suspends its task
// and is returned for ClaimLoop to report. Runs mapping to the same task are
// serialized for the whole call.
func (o *Orchestrator) HandleTask(ctx context.Context, task multicaclient.Task) (err error) {
	claimStart := time.Now()

	// Everything up to CreateRun is validation and derivation with no durable
	// side effects, so bad server data fails the claim cleanly.
	taskName, spec, rs, agentNotices, err := o.planRun(ctx, &task)
	if err != nil {
		return err
	}
	profileName, harness, profile, model := rs.profileName, rs.harness, rs.profile, rs.model
	agentNotices = append(agentNotices, unsupportedFeatureNotices(task, harness)...)

	// Hydrate before journaling so the issue revision marker is durable.
	if kindOf(task.Kind).hydrate {
		hydrated, err := o.multica.HydrateIssue(ctx, task)
		if err != nil {
			return fmt.Errorf("orchestrator: hydrate issue for task %q: %w", task.TaskID, err)
		}
		task = hydrated
	}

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
		ID:            task.TaskID,
		Kind:          task.Kind,
		WorkspaceID:   task.WorkspaceID,
		AgentID:       task.AgentID,
		Profile:       profileName,
		ActorName:     taskName,
		Endpoint:      model.Endpoint,
		Model:         model.Model,
		Vendor:        endpointVendor(model.ep),
		IssueRevision: task.IssueRevision,
		Deadline:      time.Now().UTC().Add(o.cfg.AX.RunDeadline),
		Status:        statusClaimed,
	}
	prior, ok, err := o.store.LatestReadyRunByActor(ctx, taskName)
	if err != nil {
		return fmt.Errorf("orchestrator: latest run for task %q: %w", taskName, err)
	}
	hasPrior := ok && prior.ID != task.TaskID
	if hasPrior {
		r.Fingerprint = prior.Fingerprint
		// shortcut: only the latest session resumes; a rerun naming an older journaled one starts fresh, look it up by ID if reruns need it.
		// A conversation does not move between endpoints: provider state such
		// as reasoning signatures only replays on the API that produced it.
		if task.PriorSessionID != "" && task.PriorSessionID == prior.ProviderSessionID {
			if prior.Endpoint != model.Endpoint {
				agentNotices = append(agentNotices, fmt.Sprintf("The model moved to endpoint %q; starting a new conversation.", model.Endpoint))
			} else {
				r.ProviderSessionID = prior.ProviderSessionID
			}
		}
	}

	switched, err := o.harnessSwitched(ctx, harness, task, prior, hasPrior)
	if err != nil {
		return err
	}
	if switched {
		agentNotices = append(agentNotices, fmt.Sprintf("This agent now runs on %s; it uses that harness's own workspace.", config.HarnessLabel(harness)))
	}

	if err := o.store.CreateRun(ctx, r); err != nil {
		return fmt.Errorf("orchestrator: create run %q: %w", r.ID, err)
	}
	// A failed run must not leave its task WORKING until the TTL sweep, so
	// every failure suspends it, even one whose failed mark cannot be written.
	// Remote terminations own their teardown, and ClaimLoop reports the error.
	defer func() {
		if err == nil || isRemoteTermination(err) {
			return
		}
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
		defer cancel()
		if _, err := o.markFailed(fctx, &r); err != nil {
			o.logger.Warn("mark failed run failed", "run", r.ID, "error", err)
		}
		o.suspendFailedRun(fctx, &r)
	}()

	sess, fresh, err := o.ensureTask(ctx, &r, task, rs, spec)
	o.metrics.ObserveClaimToActor(time.Since(claimStart).Seconds())
	if err != nil {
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
		return err
	}
	defer func() {
		if err := o.clearTaskToken(ctx, r.ActorName); err != nil {
			o.logger.Warn("clear task token failed", "run", r.ID, "error", err)
		}
	}()

	// Materialized every run: the agent's skills and MCP servers may have
	// changed, and stale ones must not survive into this turn.
	notices, err := o.materializeAgentConfig(ctx, task, sess, rs)
	if err != nil {
		return err
	}
	agentNotices = append(agentNotices, notices...)

	// An attached session keeps its workspace only when its last preparation
	// succeeded: a failed clone is retried.
	if ws := sess.Opened().Workspace; (fresh || ws == nil || ws.State != agentapi.WorkspaceReady) &&
		len(task.Repos) > 0 && !kindOf(r.Kind).noBootstrap {
		notices, err := o.bootstrapWorkspace(ctx, &r, sess, task)
		if err != nil {
			return err
		}
		agentNotices = append(agentNotices, notices...)
	}

	// Bound the replay window to the session's current end before the task
	// prompt, so the prompt's events are the first ones streamed.
	latest, err := sess.LatestEventID(ctx)
	if err != nil {
		return fmt.Errorf("orchestrator: event baseline for run %q: %w", r.ID, err)
	}
	if baseline := maxCursor(r.EventCursor, latest); baseline != r.EventCursor {
		if err := o.update(ctx, &r, func(rr *journal.Run) error {
			rr.EventCursor = baseline
			return nil
		}); err != nil {
			return fmt.Errorf("orchestrator: persist event baseline: %w", err)
		}
	}

	if err := o.onStart(ctx, &r, task); err != nil {
		return err
	}

	if err := o.submit(ctx, &r, sess, o.fullTurnPrompt(ctx, profile, task, agentNotices)); err != nil {
		if errors.Is(err, errSubmitUnconfirmed) {
			if _, ferr := o.fail(ctx, &r, failUnconfirmed.notice, failUnconfirmed.key); ferr != nil {
				o.logger.Warn("fail unconfirmed submission failed", "run", r.ID, "error", ferr)
			}
		}
		return err
	}

	var supplements *supplementQueue
	if task.SupplementCapable {
		q, release := o.registerSupplements(task.TaskID)
		defer release()
		supplements = q
	}
	// Supplements claimed during a turn are delivered as one more turn of the
	// same session; the run ends at a turn_end with none queued.
	turn := &turnState{Cursor: r.EventCursor}
	var completed *turnState
	// finalCtx finishes the run; keepCompletedTurn swaps it for a detached one
	// once the run deadline has ended the follow-up.
	finalCtx, cancelFinal := ctx, context.CancelFunc(func() {})
	defer func() { cancelFinal() }()
	for {
		stopPoll := o.pollSupplements(ctx, task, supplements)
		err := o.streamLoop(ctx, &r, sess, turn)
		stopPoll()
		if err != nil {
			o.ackSupplements(ctx, &r, task, supplements.drain(), false, multicaclient.SupplementTurnEnded)
			// A failed follow-up keeps the completed turn unless the run was
			// cancelled; a lost stream already posted its notice.
			if completed != nil && !errors.Is(ctx.Err(), context.Canceled) && !isRemoteTermination(err) {
				o.logger.Warn("supplement turn failed; finalizing the completed turn", "run", r.ID, "error", err)
				notice := "The follow-up turn failed; the result below is from the turn completed before it."
				if errors.Is(err, errStreamLost) {
					notice = ""
				}
				var kept bool
				finalCtx, cancelFinal, kept = o.keepCompletedTurn(ctx, &r, notice, "supplement-turn-failed")
				if kept {
					turn = completed
					break
				}
			}
			// A remote termination already persisted its terminal status and
			// reported the usage.
			if !isRemoteTermination(err) {
				o.reportUsage(ctx, &r)
			}
			return err
		}
		// One more pass catches a supplement that arrived after the last poll.
		if supplements != nil && !supplements.isUnavailable() {
			o.claimSupplements(ctx, nil, task, supplements)
		}
		batch := supplements.drain()
		if len(batch) == 0 {
			break
		}
		if err := o.submit(ctx, &r, sess, prompt.Supplements(batch)); err != nil {
			// An unconfirmed submission may still have reached the agent.
			reason := multicaclient.SupplementProviderRejected
			if errors.Is(err, errSubmitUnconfirmed) {
				reason = multicaclient.SupplementTimeout
			}
			o.ackSupplements(ctx, &r, task, batch, false, reason)
			if !errors.Is(ctx.Err(), context.Canceled) {
				// The completed turn is durable, so an undelivered follow-up never fails the run.
				o.logger.Warn("supplement submission failed; finalizing the completed turn", "run", r.ID, "error", err)
				var kept bool
				finalCtx, cancelFinal, kept = o.keepCompletedTurn(ctx, &r,
					"A follow-up comment could not be delivered to the agent; it was recorded as undelivered.", "supplement-undelivered")
				if kept {
					break
				}
			}
			o.reportUsage(ctx, &r)
			return err
		}
		o.ackSupplements(ctx, &r, task, batch, true, "")
		done := *turn
		completed = &done
		turn = &turnState{Cursor: r.EventCursor, Files: slices.Clone(turn.Files)}
	}

	if err := o.finalize(finalCtx, &r, task, sess, turn, true); err != nil {
		return err
	}
	_ = sess.Close(finalCtx)
	return nil
}

// completedTurnFinalizeTimeout bounds finalizing a completed turn after the
// run deadline ended its follow-up.
const completedTurnFinalizeTimeout = 2 * time.Minute

// keepCompletedTurn makes the completed turn the run's outcome after a failed
// follow-up: it restores the finalizing status the turn left, which the
// follow-up's submission overwrote, and posts the notice, if any. It reports
// false when the run is already terminal. The returned context finalizes the
// run and is detached once the run deadline has passed.
func (o *Orchestrator) keepCompletedTurn(ctx context.Context, r *journal.Run, notice, noticeKey string) (context.Context, context.CancelFunc, bool) {
	fctx, cancel := ctx, context.CancelFunc(func() {})
	if ctx.Err() != nil {
		fctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), completedTurnFinalizeTimeout)
	}
	kept, err := o.restoreCompletedTurn(fctx, r, notice, noticeKey)
	if err != nil {
		// finalize still completes the durable turn and writes done.
		o.logger.Warn("restore finalizing status failed", "run", r.ID, "error", err)
		return fctx, cancel, true
	}
	return fctx, cancel, kept
}

// fullTurnPrompt is the task prompt plus its attachment blocks and the
// runtime notices about configured items the run does not get.
func (o *Orchestrator) fullTurnPrompt(ctx context.Context, profile config.Profile, task multicaclient.Task, notices []string) string {
	text := prompt.Task(profile, task)
	if blocks := o.buildPromptAttachments(ctx, task); blocks != "" {
		text += "\n\n" + blocks
	}
	if block := prompt.RuntimeNotices(notices); block != "" {
		text += "\n\n" + block
	}
	return text
}

// bootstrapWorkspace has the agent server clone the repositories, one into
// the workdir or several side by side, and returns its notices. The checkout
// is idempotent: a clone fetches instead.
func (o *Orchestrator) bootstrapWorkspace(ctx context.Context, r *journal.Run, sess Session, task multicaclient.Task) ([]string, error) {
	repos := make([]agentapi.Repo, 0, len(task.Repos))
	for _, repo := range task.Repos {
		dir := repo.Name
		if len(task.Repos) == 1 {
			dir = ""
		}
		repos = append(repos, agentapi.Repo{URL: repo.URL, Ref: repo.Ref, Dir: dir})
	}
	wctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	ws, err := o.prepareWorkspace(wctx, r, sess, repos)
	switch {
	case isRemoteTermination(err):
		return nil, err
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case wctx.Err() != nil:
		return nil, deadlineError(r, r.Deadline)
	case err != nil:
		return nil, fmt.Errorf("orchestrator: bootstrap workspace for run %q: %w", r.ID, err)
	case ws.State != agentapi.WorkspaceReady:
		return nil, fmt.Errorf("orchestrator: bootstrap workspace for run %q: %s", r.ID, ws.Error)
	}
	return ws.Notices, nil
}

// prepareWorkspace waits out the preparation while polling Multica, so a
// cancel aborts the clone.
func (o *Orchestrator) prepareWorkspace(ctx context.Context, r *journal.Run, sess Session, repos []agentapi.Repo) (agentapi.Workspace, error) {
	if err := sess.PrepareWorkspace(ctx, repos); err != nil {
		return agentapi.Workspace{}, err
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	idle := make(chan error, 1)
	go func() { idle <- sess.WaitIdle(wctx) }()
	statusPoll := time.NewTicker(o.taskStatusInterval)
	defer statusPoll.Stop()
	for waiting := true; waiting; {
		select {
		case err := <-idle:
			if err != nil {
				return agentapi.Workspace{}, err
			}
			waiting = false
		case <-statusPoll.C:
			if err := o.checkTaskStatus(ctx, r, sess); err != nil {
				return agentapi.Workspace{}, err
			}
		}
	}
	info, err := sess.Info(ctx)
	if err != nil {
		return agentapi.Workspace{}, err
	}
	if info.Workspace == nil {
		return agentapi.Workspace{}, errors.New("the session reports no workspace")
	}
	return *info.Workspace, nil
}

// ClaimLoop runs the Multica claim loop, executing each task in its own
// goroutine under the concurrency semaphore. Run errors are reported via
// FailTask here. It returns on cancellation or lost runtime access, after
// in-flight runs drain.
func (o *Orchestrator) ClaimLoop(ctx context.Context) error {
	var wg sync.WaitGroup
	err := o.multica.ClaimLoop(ctx, func(hctx context.Context, task multicaclient.Task) {
		select {
		case <-hctx.Done():
			o.releaseClaim(hctx, task)
			return
		case o.sem <- struct{}{}:
		}
		// Both select arms can be ready during shutdown; never start a run
		// whose claim context is already cancelled.
		if hctx.Err() != nil {
			<-o.sem
			o.releaseClaim(hctx, task)
			return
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
				if r, rerr := o.store.Run(fctx, task.TaskID); rerr == nil {
					task.SessionID = r.ProviderSessionID
				}
				if ferr := o.multica.FailTask(fctx, task, err.Error()); ferr != nil {
					o.logger.Warn("report failed run failed", "run", task.TaskID, "error", ferr)
				}
				fcancel()
			}
		})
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
		if err := o.multica.FailTask(cctx, task, "runtime shutting down before task start"); err != nil {
			o.logger.Warn("release claim failed", "task", task.TaskID, "error", err)
		}
	}
}

// CancelRuns cancels every in-flight run's context. Shutdown calls it when the
// drain window expires so a run wedged past its deadline cannot hold the drain.
func (o *Orchestrator) CancelRuns() {
	o.cancelRuns()
}

// runSpec is what a run resolved from its runtime.
type runSpec struct {
	profileName string
	profile     config.Profile
	harness     string
	model       runModel
	// gw is the task gateway's derived egress.
	gw gateway.Derived
}

// ReloadConfig atomically swaps the reloadable configuration. In-flight runs
// keep the profile they resolved. Runtimes are registered at startup, so a
// config that changes them is refused.
func (o *Orchestrator) ReloadConfig(cfg config.Config) error {
	if changes := config.RuntimeChanges(o.cfg, cfg); len(changes) > 0 {
		return fmt.Errorf("orchestrator: runtimes are registered at startup, so a restart is required for: %s", strings.Join(changes, ", "))
	}
	next := o.liveConfig().WithReloadable(cfg)
	o.liveCfg.Store(&next)
	return nil
}

func (o *Orchestrator) resolveProfile(runtimeID string) (string, string, config.Profile, config.Config, error) {
	live := o.liveConfig()
	name, harness, ok := o.runtimeProfile(runtimeID)
	if !ok {
		return "", "", config.Profile{}, live, fmt.Errorf("orchestrator: resolve profile: runtime %q is not registered by this bridge", runtimeID)
	}
	return name, harness, live.Profiles[name], live, nil
}

func (o *Orchestrator) runtimeProfile(runtimeID string) (string, string, bool) {
	for _, rt := range o.multica.Runtimes() {
		if rt.ID == runtimeID {
			return rt.Profile, rt.Harness, true
		}
	}
	return "", "", false
}

// harnessSwitched reports whether the entity's latest ready run, across every
// harness's task, ran on another harness than this claim's.
func (o *Orchestrator) harnessSwitched(ctx context.Context, harness string, task multicaclient.Task, prior journal.Run, hasPrior bool) (bool, error) {
	for _, h := range agentapi.Harnesses() {
		if h == harness {
			continue
		}
		name, _, err := TaskNameFor(o.runtimeKey, h, task)
		if err != nil {
			return false, err
		}
		other, ok, err := o.store.LatestReadyRunByActor(ctx, name)
		if err != nil {
			return false, fmt.Errorf("orchestrator: latest run for task %q: %w", name, err)
		}
		if ok && other.ID != task.TaskID && (!hasPrior || other.UpdatedAt.After(prior.UpdatedAt)) {
			return true, nil
		}
	}
	return false, nil
}
