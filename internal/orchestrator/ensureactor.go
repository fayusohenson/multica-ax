package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Substrate actor states that the orchestrator acts on. The client normalizes
// the ateapi enum to these strings (see substrate.ActorState).
const (
	actorSuspended = "SUSPENDED"
	actorRunning   = "RUNNING"
	actorCrashed   = "CRASHED"
)

// ensureActor makes the run's actor and provider session ready. The returned
// fresh flag tells HandleTask whether the actor needs a bootstrap clone: it is
// true when the actor was newly created, recreated on a fingerprint mismatch, or
// when a resumed actor's provider session could not be re-attached (R17).
//
// Store methods are deliberately never called inside an UpdateRun callback: the
// sqlite journal uses a single-connection pool, so a nested call would deadlock.
func (o *Orchestrator) ensureActor(ctx context.Context, r *journal.Run, task multicaclient.Task, p config.Profile, agentCreds []config.HostCredential) (provider.Session, bool, error) {
	actorName := r.ActorName
	if actorName == "" {
		actorName = actorNameFor(task, r)
	}
	// The name doubles as the continuity key; reject bad data rather than sanitizing (see validateActorName).
	if err := validateActorName(actorName); err != nil {
		return nil, false, err
	}
	currentFP := journal.Fingerprint(r.Profile, p, task.RepoURL, task.Branch)

	fresh, err := o.ensureSubstrateActor(ctx, actorName, r, currentFP, r.Kind == journal.RunKindSquad, p.ActorTemplate)
	if err != nil {
		return nil, false, err
	}

	// The egress policy is a per-actor child that ordinary actors do not
	// inherit from their template. Apply (or backfill) it after lifecycle
	// reconciliation and before any provider session exists, so a missing policy
	// can never leave the actor silently deny-all for a run.
	if err := o.ensureEgressPolicy(ctx, actorName, r.Profile, p, task.AgentID, agentCreds, p.MCPHosts); err != nil {
		return nil, false, err
	}

	prov, err := o.ProviderFor(r.Profile, actorName)
	if err != nil {
		return nil, false, fmt.Errorf("orchestrator: provider for profile %q: %w", r.Profile, err)
	}
	// The claim's per-agent model (from the Multica model picker, which this
	// bridge's catalog feeds) wins over the profile's model.
	opts := o.sessionModelOpts(p, task.AgentModel)

	var sess provider.Session
	switch {
	case !fresh && r.ProviderSessionID != "":
		// Resumed actor with a durable provider session: re-attach (with
		// bounded backoff for transient router errors) without creating a
		// duplicate session. If the session is definitively gone, start a
		// fresh one and let the caller bootstrap again (the actor itself
		// stays).
		sess, err = o.attachWithRetry(ctx, prov, r.ProviderSessionID, opts)
		if errors.Is(err, provider.ErrSessionGone) {
			sess, err = o.startWithRetry(ctx, prov, opts)
			if err != nil {
				return nil, false, fmt.Errorf("orchestrator: start provider session after session loss: %w", err)
			}
			fresh = true
		} else if err != nil {
			return nil, false, fmt.Errorf("orchestrator: attach provider session: %w", err)
		}
	default:
		// A fresh actor's server may still be booting (the real OpenCode
		// binary takes seconds to bind); retry like the attach path does.
		sess, err = o.startWithRetry(ctx, prov, opts)
		if err != nil {
			return nil, false, fmt.Errorf("orchestrator: start provider session: %w", err)
		}
	}

	providerSessionID := sess.SessionID()
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.ActorName = actorName
		rr.Fingerprint = currentFP
		rr.ProviderSessionID = providerSessionID
		return nil
	}); err != nil {
		return nil, false, fmt.Errorf("orchestrator: persist actor state: %w", err)
	}
	// Keep the caller's copy in sync for submitTurn and later tasks.
	r.ActorName = actorName
	r.Fingerprint = currentFP
	r.ProviderSessionID = providerSessionID

	// TouchActor must run outside UpdateRun (single-connection pool).
	if err := o.Store.TouchActor(ctx, actorName, time.Now().UTC()); err != nil {
		return nil, false, fmt.Errorf("orchestrator: touch actor: %w", err)
	}

	return sess, fresh, nil
}

// ensureSubstrateActor reconciles the actor's lifecycle state and reports
// whether the caller must treat the workspace as fresh. templateName is the
// resolved profile's ActorTemplate (not the profile name).
func (o *Orchestrator) ensureSubstrateActor(ctx context.Context, actorName string, r *journal.Run, currentFP string, alwaysFresh bool, templateName string) (bool, error) {
	st, err := o.Substrate.ActorState(ctx, actorName)
	if err != nil {
		return false, fmt.Errorf("orchestrator: actor %q state: %w", actorName, err)
	}

	// A transitional observation is normal, not fatal: finalize suspends the
	// actor asynchronously, so a follow-up turn on the same actor can land
	// inside the SUSPENDING window. Never guess: wait for the actor to settle
	// into a state the machine acts on, bounded by the run context (the run
	// deadline), and re-read.
	for !isHandledActorState(st.State) {
		if !sleepCtx(ctx, o.settleInterval()) {
			return false, fmt.Errorf("orchestrator: actor %q is in state %q and did not settle before the run deadline: %w",
				actorName, st.State, ctx.Err())
		}
		if st, err = o.Substrate.ActorState(ctx, actorName); err != nil {
			return false, fmt.Errorf("orchestrator: actor %q state while waiting to settle: %w", actorName, err)
		}
	}

	if alwaysFresh {
		// Squad actors are ephemeral per run: discard any prior actor under the
		// same name rather than resuming its state.
		if st.State != substrate.StateNotFound {
			if err := o.deleteExisting(ctx, actorName); err != nil {
				return false, err
			}
		}
		return true, o.createAndResume(ctx, actorName, templateName)
	}

	switch st.State {
	case substrate.StateNotFound:
		if err := o.createAndResume(ctx, actorName, templateName); err != nil {
			return false, err
		}
		return true, nil

	case actorSuspended, actorRunning:
		// A non-empty stored fingerprint must match the current profile/repo/
		// branch. Anything else means the durable actor state is stale and must
		// be replaced (Review Focus #5).
		if r.Fingerprint != "" && r.Fingerprint == currentFP {
			if err := o.resumeWithRetry(ctx, actorName); err != nil {
				return false, fmt.Errorf("orchestrator: resume actor %q: %w", actorName, err)
			}
			return false, nil
		}
		if err := o.deleteExisting(ctx, actorName); err != nil {
			return false, err
		}
		if err := o.createAndResume(ctx, actorName, templateName); err != nil {
			return false, err
		}
		return true, nil

	case actorCrashed:
		if err := o.Substrate.RevertActor(ctx, actorName); err != nil {
			return false, fmt.Errorf("orchestrator: revert crashed actor %q: %w", actorName, err)
		}
		if err := o.resumeWithRetry(ctx, actorName); err != nil {
			return false, fmt.Errorf("orchestrator: resume reverted actor %q: %w", actorName, err)
		}
		return false, nil

	default:
		// Defensive: the settle loop above guarantees a handled state, but an
		// unknown state must still never be guessed at.
		return false, fmt.Errorf("orchestrator: actor %q is in unexpected state %q", actorName, st.State)
	}
}

// isHandledActorState reports whether the actor lifecycle state machine can
// act on this state. Transitional states (RESUMING, SUSPENDING, DELETING,
// REVERTING, UNSPECIFIED, empty) must be waited out instead.
func isHandledActorState(state string) bool {
	switch state {
	case substrate.StateNotFound, actorSuspended, actorRunning, actorCrashed:
		return true
	}
	return false
}

func (o *Orchestrator) settleInterval() time.Duration {
	if o.actorSettleInterval > 0 {
		return o.actorSettleInterval
	}
	return defaultActorSettleInterval
}

// resumeExhaustedAttempts bounds the retry budget for a temporarily full
// worker pool (gRPC ResourceExhausted): golden actors and snapshots occupy
// worker room transiently, matching the router's own parking semantics.
const resumeExhaustedAttempts = 5

// resumeWithRetry resumes an actor, waiting out transient pool saturation.
// Each attempt is latency-observed; the backoff reuses the actor-settle
// cadence and every retry honors the run context.
func (o *Orchestrator) resumeWithRetry(ctx context.Context, actorName string) error {
	var lastErr error
	for attempt := range resumeExhaustedAttempts {
		if attempt > 0 {
			if !sleepCtx(ctx, o.settleInterval()) {
				return lastErr
			}
		}
		start := time.Now()
		_, lastErr = o.Substrate.ResumeActor(ctx, actorName)
		o.observeActorResume(time.Since(start).Seconds())
		if lastErr == nil || !substrate.IsResourceExhausted(lastErr) {
			return lastErr
		}
		o.logger.Warn("worker pool temporarily full; retrying actor resume",
			"actor", actorName, "attempt", attempt+1, "error", lastErr)
	}
	return lastErr
}

// ensureEgressPolicy builds and applies the actor's singleton egress policy.
// The refs are deterministic so setup's placeholder Secrets match what the
// runtime resolves. An empty rule set means deny-all (the absence of a policy),
// so the adapter is never called with an empty slice.
//
// Git rules follow credential availability: a host with a usable credential
// gets the Basic header replaced; a host without one (absent, empty, or still
// the setup placeholder) stays in the policy as a pass-through rule, so
// public repositories clone anonymously instead of being denied outright.
// Model, Multica and agent credentials are required; a placeholder there
// keeps the rule (the gateway injects the placeholder and the run fails
// loudly upstream).
func (o *Orchestrator) ensureEgressPolicy(ctx context.Context, actorName, profileName string, p config.Profile, agentID string, agentCredsIn []config.HostCredential, mcpHosts []string) error {
	gitCreds := make(map[string]substrate.CredentialRef, len(p.GitHosts))
	for _, host := range p.GitHosts {
		if strings.TrimSpace(host) == "" {
			continue
		}
		ref := substrate.GitCredentialRef(o.Cfg.Substrate.CredentialNamespace, profileName, host)
		value, err := o.Credentials.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key)
		switch {
		case err == nil && value != "" && value != substrate.PlaceholderSecretValue:
			gitCreds[host] = ref
		case errors.Is(err, substrate.ErrNotFound), errors.Is(err, substrate.ErrSecretKeyMissing),
			// A Secret that exists but holds the setup placeholder (or is
			// empty) is "no usable credential" too — and it arrives with a
			// nil error, so it must be classified here or the default
			// branch would wrap nil and fail the claim.
			err == nil && (value == "" || value == substrate.PlaceholderSecretValue):
			o.logger.Warn("no usable git credential for host; pass-through egress rule (public clones stay anonymous)",
				"actor", actorName, "profile", profileName, "host", host)
		default:
			return fmt.Errorf("orchestrator: check git credential for actor %q host %q: %w", actorName, host, err)
		}
	}
	modelCred := substrate.ModelCredentialRef(o.Cfg.Substrate.CredentialNamespace, profileName)
	multicaCred := substrate.TaskTokenCredentialRef(o.Cfg.Substrate.CredentialNamespace, actorName)

	// Agent-scoped credentials: one deterministic Secret per (agent, host);
	// only this agent's runs get the rule.
	agentCreds := make(map[string]substrate.AgentCred, len(agentCredsIn))
	for _, cred := range agentCredsIn {
		host := strings.ToLower(strings.TrimSpace(cred.Host))
		if host == "" {
			continue
		}
		agentCreds[host] = substrate.AgentCred{
			Header: cred.Header,
			Prefix: cred.Prefix,
			Ref:    substrate.AgentCredentialRef(o.Cfg.Substrate.CredentialNamespace, agentID, host),
		}
	}

	// MCP hosts allowlisted by the profile get egress rules so an
	// agent-configured remote server can actually reach its endpoint. No
	// credential: an MCP host that needs auth gets an agent-scoped
	// credential via the binding.
	// Operator-declared MCP credentials: one Secret per (profile, host) —
	// deterministic, or the operator's named override — matched by the
	// lowercase host keys the rule assembly and the per-run placeholder
	// injection both use.
	mcpCreds := make(map[string]substrate.CredentialRef, len(p.MCPAuth))
	for host, cred := range p.MCPAuth {
		ref := substrate.MCPCredentialRef(o.Cfg.Substrate.CredentialNamespace, profileName, host)
		if cred.SecretName != "" {
			ref.Secret = substrate.SanitizeSecretName(cred.SecretName)
		}
		if cred.SecretKey != "" {
			ref.Key = cred.SecretKey
		}
		mcpCreds[host] = ref
	}

	rules, warnings := substrate.DefaultEgressRules(p, o.multicaEgressHost, gitCreds, modelCred, multicaCred, agentCreds, mcpHosts, mcpCreds)
	for _, warning := range warnings {
		o.logger.Warn("egress rule skipped", "actor", actorName, "reason", warning)
	}
	if len(rules) == 0 {
		// Deny-all is the absence of a policy (the ateapi has no delete RPC),
		// but a stale broader policy from an earlier run must never keep
		// applying: the security model promises a stale actor cannot retain a
		// broader policy. If one exists while the profile now authorizes
		// nothing, fail loudly instead of silently running over-broad; the
		// operator restores the credentials/profile or deletes the actor.
		has, err := o.Substrate.HasEgressPolicy(ctx, actorName)
		if err != nil {
			return fmt.Errorf("orchestrator: check egress policy for actor %q: %w", actorName, err)
		}
		if has {
			return fmt.Errorf("orchestrator: actor %q has an egress policy but profile %q now authorizes no egress; delete the actor or restore the profile credentials", actorName, profileName)
		}
		o.logger.Warn("no egress rules for actor; policy is deny-all", "actor", actorName, "profile", profileName)
		return nil
	}
	if err := o.Substrate.EnsureEgressPolicy(ctx, actorName, rules); err != nil {
		return fmt.Errorf("orchestrator: ensure egress policy for actor %q: %w", actorName, err)
	}
	return nil
}

// deleteExisting suspends (durable snapshot) then deletes an actor that must be
// replaced under the same name. A concurrently-disappeared actor is tolerated.
func (o *Orchestrator) deleteExisting(ctx context.Context, actorName string) error {
	if err := o.Substrate.SuspendActor(ctx, actorName, false); err != nil && !errors.Is(err, substrate.ErrNotFound) {
		return fmt.Errorf("orchestrator: suspend stale actor %q: %w", actorName, err)
	}
	if err := o.Substrate.DeleteActor(ctx, actorName); err != nil && !errors.Is(err, substrate.ErrNotFound) {
		return fmt.Errorf("orchestrator: delete stale actor %q: %w", actorName, err)
	}
	return nil
}

func (o *Orchestrator) createAndResume(ctx context.Context, actorName, templateName string) error {
	if err := o.Substrate.CreateActor(ctx, actorName, templateName); err != nil {
		if errors.Is(err, substrate.ErrNotFound) {
			// The versioned template is gone although a memoized claim-time
			// provisioning succeeded (an operator's manual old-template
			// cleanup can hit the live one). Drop the memo so the next
			// claim re-provisions instead of failing every run until a
			// bridge restart.
			o.invalidateTemplateEnsured(templateName)
		}
		return fmt.Errorf("orchestrator: create actor %q: %w", actorName, err)
	}
	if err := o.resumeWithRetry(ctx, actorName); err != nil {
		return fmt.Errorf("orchestrator: resume new actor %q: %w", actorName, err)
	}
	return nil
}

// validateActorName reports whether name is a valid lowercase RFC-1123 label
// (lowercase alphanumerics and '-', at most 63 characters, no leading/trailing
// '-'). Actor names become Kubernetes object names, which are lowercase-only,
// and the lowercased task-token Secret name must never fold two distinct
// entities onto one Secret — so uppercase is bad server data like any other
// non-label character. Distinct entities must never collapse onto one name,
// so callers reject instead of sanitizing (contrast
// substrate.SanitizeSecretName).
func validateActorName(name string) error {
	if name == "" || len(name) > 63 {
		return fmt.Errorf("orchestrator: invalid actor name %q: must be 1-63 characters", name)
	}
	isLowerAlnum := func(c byte) bool {
		return c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
	}
	if !isLowerAlnum(name[0]) || !isLowerAlnum(name[len(name)-1]) {
		return fmt.Errorf("orchestrator: invalid actor name %q: must start and end with a lowercase alphanumeric", name)
	}
	for i := 0; i < len(name); i++ {
		if c := name[i]; !isLowerAlnum(c) && c != '-' {
			return fmt.Errorf("orchestrator: invalid actor name %q: only lowercase alphanumerics and '-' are allowed", name)
		}
	}
	return nil
}

// validateRepoURL reports whether the claim's repository URL is an https URL.
// The bootstrap prompt interpolates it into a shell clone command, and the
// runtime's egress design is HTTPS-only (SSH git is unsupported by
// construction), so an ssh:// or git@host:... remote is bad server data: it
// must fail the claim before any durable write instead of surfacing as a
// confusing mid-run failure inside the sandbox. An empty URL is valid
// (repo-less chat and squad tasks never clone).
func validateRepoURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("orchestrator: repository URL %q is not a valid https URL; this runtime clones over https only (SSH remotes are unsupported)", raw)
	}
	return nil
}

// actorNameFor derives the deterministic actor name (R16). Issue and chat
// actors are named after their long-lived entity so follow-ups resume them;
// squad actors are per run.
func actorNameFor(task multicaclient.Task, r *journal.Run) string {
	taskID := task.TaskID
	if taskID == "" {
		taskID = r.TaskID
	}
	switch task.Kind {
	case journal.RunKindChat:
		if task.ChatSessionID != "" {
			return "multica-chat-" + task.ChatSessionID
		}
		return "multica-chat-" + taskID
	case journal.RunKindSquad:
		return "multica-squad-" + taskID
	default:
		if task.IssueID != "" {
			return "multica-issue-" + task.IssueID
		}
		return "multica-issue-" + taskID
	}
}
