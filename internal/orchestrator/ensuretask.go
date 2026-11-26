package orchestrator

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
	v1 "github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"
)

// isHandledTaskState reports whether the ensure state machine acts on state;
// every other state is transitional and waited out.
func isHandledTaskState(state v1.TaskState) bool {
	return state == v1.TaskState_TASK_STATE_SUSPENDED || state == v1.TaskState_TASK_STATE_WORKING ||
		isExecutionTerminalTaskState(state)
}

// isExecutionTerminalTaskState reports whether a task cannot be resumed.
// AX has no revert, so such a task is deleted and recreated.
func isExecutionTerminalTaskState(state v1.TaskState) bool {
	switch state {
	case v1.TaskState_TASK_STATE_COMPLETED, v1.TaskState_TASK_STATE_CANCELLED, v1.TaskState_TASK_STATE_FAILED:
		return true
	}
	return false
}

// isProvisioningFailure reports a task AX failed to provision or resume, e.g.
// on a full worker pool; AX lets it be resumed again. A crashed or vanished
// actor is also FAILED without an outcome, told apart by its Ready reason.
func isProvisioningFailure(t *v1.Task) bool {
	st := t.GetStatus()
	if st.GetState() != v1.TaskState_TASK_STATE_FAILED || st.GetOutcome() != nil {
		return false
	}
	reason := readyReason(t)
	return reason != v1.ReasonSandboxCrashed && reason != v1.ReasonActorNotFound
}

// isCrashedTask reports whether AX reports the task's sandbox as crashed.
func isCrashedTask(t *v1.Task) bool {
	return t.GetStatus().GetState() == v1.TaskState_TASK_STATE_FAILED && readyReason(t) == v1.ReasonSandboxCrashed
}

// readyReason returns the reason of the task's Ready condition.
func readyReason(t *v1.Task) string {
	for _, c := range t.GetStatus().GetConditions() {
		if c.GetType() == v1.ConditionReady {
			return c.GetReason()
		}
	}
	return ""
}

// taskNameFor derives the deterministic AX task name and the entity ID it is
// named after. Issue tasks are per (agent, issue), doc tasks per (agent, doc)
// and chat tasks per chat session (itself per agent), matching Multica's
// resume keys, so follow-ups resume them; squad, quick-create and autopilot
// tasks are per run. Invalid server data is rejected, never sanitized, because
// the name is the continuity key.
func taskNameFor(runtimeKey string, task multicaclient.Task) (string, string, error) {
	entityType := task.Kind
	entityID := task.TaskID
	switch task.Kind {
	case journal.RunKindChat:
		if task.ChatSessionID != "" {
			entityID = task.ChatSessionID
		}
	case journal.RunKindSquad, journal.RunKindQuickCreate, journal.RunKindAutopilot:
	case journal.RunKindDoc:
		entityID = task.DocID
	default:
		entityType = journal.RunKindIssue
		if task.IssueID != "" {
			entityID = task.IssueID
		}
	}
	nameID := entityID
	if entityType == journal.RunKindIssue || entityType == journal.RunKindDoc {
		nameID = task.AgentID + "-" + entityID
	}
	name, err := ax.TaskName(runtimeKey, entityType, nameID)
	if err != nil {
		return "", "", fmt.Errorf("orchestrator: invalid task name for entity %s/%q: %w", entityType, nameID, err)
	}
	return name, entityID, nil
}

// ensureTask makes the run's task (r.ActorName) and provider session ready.
// fresh reports whether the workspace needs a bootstrap: the task was
// (re)created, or the run could not re-attach a journaled session and started
// a new one, which leaves the workspace's provenance unknown.
//
// Store methods must never be called inside an UpdateRun callback: the sqlite
// journal uses a single-connection pool, so a nested call would deadlock.
func (o *Orchestrator) ensureTask(ctx context.Context, r *journal.Run, task multicaclient.Task, p config.Profile, shape taskShape, rules []*ateapipb.EgressRule, currentFP string) (provider.Session, bool, error) {
	taskName := r.ActorName
	fresh, working, err := o.ensureAXTask(ctx, taskName, r, task, shape, rules, currentFP)
	if err != nil {
		return nil, false, err
	}

	prov, err := o.providerFor(r.Profile, taskName)
	if err != nil {
		return nil, false, fmt.Errorf("orchestrator: provider for profile %q: %w", r.Profile, err)
	}
	opts := sessionOpts(p, task.AgentModel)

	sess, fresh, err := o.openSession(ctx, prov, opts, r.ProviderSessionID, taskName, fresh)
	if err != nil && working && ctx.Err() == nil {
		// An exited agent server leaves its task WORKING, as AX does not watch
		// the command; a suspend and cold resume restarts it on the same disk.
		o.logger.Warn("agent server of a working task is unreachable; restarting the task", "task", taskName, "error", err)
		if _, err := o.ax.SuspendTask(ctx, o.axAtespace(), taskName); err != nil {
			return nil, false, fmt.Errorf("orchestrator: suspend task %q to restart it: %w", taskName, err)
		}
		if fresh, _, err = o.ensureAXTask(ctx, taskName, r, task, shape, rules, currentFP); err != nil {
			return nil, false, err
		}
		sess, fresh, err = o.openSession(ctx, prov, opts, r.ProviderSessionID, taskName, fresh)
	}
	if err != nil {
		return nil, false, err
	}

	providerSessionID := sess.SessionID()
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.Fingerprint = currentFP
		rr.ProviderSessionID = providerSessionID
		return nil
	}); err != nil {
		return nil, false, fmt.Errorf("orchestrator: persist task state: %w", err)
	}
	r.Fingerprint = currentFP
	r.ProviderSessionID = providerSessionID

	if err := o.store.TouchActor(ctx, taskName, time.Now().UTC()); err != nil {
		return nil, false, fmt.Errorf("orchestrator: touch task activity: %w", err)
	}
	return sess, fresh, nil
}

// openSession attaches the journaled session, or starts a new one, and
// reports whether the workspace must be treated as fresh.
func (o *Orchestrator) openSession(ctx context.Context, prov provider.Provider, opts provider.SessionOpts, sessionID, taskName string, fresh bool) (provider.Session, bool, error) {
	if !fresh && sessionID != "" {
		sess, err := o.attachWithRetry(ctx, prov, sessionID)
		if err == nil {
			return sess, false, nil
		}
		if !errors.Is(err, provider.ErrSessionGone) {
			return nil, false, fmt.Errorf("orchestrator: attach provider session: %w", err)
		}
	}
	var sess provider.Session
	var err error
	if fresh {
		sess, err = o.startOnNewTask(ctx, prov, opts, taskName)
	} else {
		sess, err = o.startWithRetry(ctx, prov, opts)
	}
	if err != nil {
		return nil, false, fmt.Errorf("orchestrator: start provider session: %w", err)
	}
	return sess, true, nil
}

// ensureAXTask reconciles the AX task's lifecycle state and reports whether
// the caller must treat the workspace as fresh, and whether the task was
// already WORKING.
func (o *Orchestrator) ensureAXTask(ctx context.Context, taskName string, r *journal.Run, task multicaclient.Task, shape taskShape, rules []*ateapipb.EgressRule, currentFP string) (fresh, working bool, err error) {
	t, err := o.ax.GetTask(ctx, o.axAtespace(), taskName)
	if errors.Is(err, ax.ErrNotFound) {
		return true, false, o.createAndResumeTask(ctx, taskName, task, shape, rules)
	}
	if err != nil {
		return false, false, fmt.Errorf("orchestrator: task %q state: %w", taskName, err)
	}

	// Transitional states are normal (finalize suspends asynchronously, a new
	// task is QUEUED while provisioning): wait them out within the run deadline.
	for !isHandledTaskState(t.GetStatus().GetState()) {
		if !sleepCtx(ctx, o.taskSettleInterval) {
			return false, false, fmt.Errorf("orchestrator: task %q is in state %q and did not settle before the run deadline: %w",
				taskName, t.GetStatus().GetState(), ctx.Err())
		}
		if t, err = o.ax.GetTask(ctx, o.axAtespace(), taskName); err != nil {
			return false, false, fmt.Errorf("orchestrator: task %q state while waiting to settle: %w", taskName, err)
		}
	}

	state := t.GetStatus().GetState()
	switch {
	case r.Kind == journal.RunKindSquad || r.Kind == journal.RunKindQuickCreate || r.Kind == journal.RunKindAutopilot:
		// Squad, quick-create and autopilot tasks are per run and never resume
		// prior state.
	case state == v1.TaskState_TASK_STATE_SUSPENDED || state == v1.TaskState_TASK_STATE_WORKING || isProvisioningFailure(t):
		// A task bakes in its whole runtime shape (the fingerprint, including
		// the gateway rules), so any drift means it must be replaced.
		if r.Fingerprint == "" || r.Fingerprint != currentFP {
			break
		}
		// A missing gateway is one cause AX reports as a provisioning failure,
		// so check it against AX rather than the memo.
		if isProvisioningFailure(t) {
			o.gatewaysMu.Lock()
			delete(o.gatewaysEnsured, taskName)
			o.gatewaysMu.Unlock()
			if _, err := o.ensureGateway(ctx, taskName, rules); err != nil {
				return false, false, err
			}
		}
		if err := o.resumeWithRetry(ctx, taskName); err != nil {
			return false, false, fmt.Errorf("orchestrator: resume task %q: %w", taskName, err)
		}
		return false, state == v1.TaskState_TASK_STATE_WORKING, nil
	case isExecutionTerminalTaskState(state):
	default:
		return false, false, fmt.Errorf("orchestrator: task %q is in unexpected state %q", taskName, state)
	}
	if err := o.deleteTaskAndGateway(ctx, taskName); err != nil {
		return false, false, err
	}
	return true, false, o.createAndResumeTask(ctx, taskName, task, shape, rules)
}

func (o *Orchestrator) axAtespace() string { return o.cfg.AX.Atespace }

// maxResumeBackoff caps the wait between resume retries.
const maxResumeBackoff = 16 * time.Second

// resumeWithRetry resumes a task, waiting out a full worker pool or a briefly
// unavailable ax-server for up to resumeRetryBudget, backing off from
// taskSettleInterval.
func (o *Orchestrator) resumeWithRetry(ctx context.Context, taskName string) error {
	deadline := time.Now().Add(o.resumeRetryBudget)
	wait := o.taskSettleInterval
	for attempt := 1; ; attempt++ {
		start := time.Now()
		_, err := o.ax.ResumeTask(ctx, o.axAtespace(), taskName)
		o.metrics.ObserveActorResume(time.Since(start).Seconds())
		if err == nil || !ax.IsTransient(err) || time.Now().Add(wait).After(deadline) {
			return err
		}
		o.logger.Warn("task resume failed transiently; retrying",
			"task", taskName, "attempt", attempt, "error", err)
		if !sleepCtx(ctx, wait) {
			return err
		}
		wait = min(2*wait, maxResumeBackoff)
	}
}

// deleteTaskAndGateway deletes a task and its per-task gateway and forgets the
// gateway memo entry. Neither AX delete is idempotent, so NotFound is success.
// The task goes first so an interrupted teardown leaves at worst an orphaned
// gateway, never a task bound to a missing one.
func (o *Orchestrator) deleteTaskAndGateway(ctx context.Context, taskName string) error {
	if err := o.ax.DeleteTask(ctx, o.axAtespace(), taskName); err != nil && !errors.Is(err, ax.ErrNotFound) {
		return fmt.Errorf("orchestrator: delete stale task %q: %w", taskName, err)
	}
	if err := o.ax.DeleteGateway(ctx, o.axAtespace(), taskName); err != nil && !errors.Is(err, ax.ErrNotFound) {
		return fmt.Errorf("orchestrator: delete stale task %q gateway: %w", taskName, err)
	}
	o.gatewaysMu.Lock()
	delete(o.gatewaysEnsured, taskName)
	o.gatewaysMu.Unlock()
	return nil
}

// createAndResumeTask ensures the task's gateway (AX rejects binding a missing
// one), creates the task and resumes it.
func (o *Orchestrator) createAndResumeTask(ctx context.Context, taskName string, task multicaclient.Task, shape taskShape, rules []*ateapipb.EgressRule) error {
	gwName, err := o.ensureGateway(ctx, taskName, rules)
	if err != nil {
		return err
	}
	if !config.ValidDigest(shape.Image) {
		return fmt.Errorf("orchestrator: create task %q: image %q must be pinned by a sha256 digest (…@sha256:<64 hex chars>)", taskName, shape.Image)
	}
	t := o.buildTaskSpec(taskName, task, shape, gwName)
	if err := ax.ValidateTaskSpec(t); err != nil {
		return fmt.Errorf("orchestrator: validate task %q: %w", taskName, err)
	}
	if _, err := o.ax.CreateTask(ctx, t); err != nil {
		return fmt.Errorf("orchestrator: create task %q: %w", taskName, err)
	}
	if err := o.resumeWithRetry(ctx, taskName); err != nil {
		return fmt.Errorf("orchestrator: resume new task %q: %w", taskName, err)
	}
	return nil
}

// taskShape is what a created task bakes in from its profile.
type taskShape struct {
	Image string
	Env   map[string]string
	Debug bool
}

// taskShapeFor projects the profile's image and task env from the live config
// and the task's derived rules. The warnings describe profiles that could not
// contribute to the env.
func taskShapeFor(live config.Config, profileName string, rules []*ateapipb.EgressRule) (taskShape, []string, error) {
	env, warnings, err := kube.ActorTaskEnv(live, profileName)
	if err != nil {
		return taskShape{}, nil, fmt.Errorf("orchestrator: project task env: %w", err)
	}
	p := live.Profiles[profileName]
	if auth := gitAuthEnv(p, rules); auth != "" {
		env[gitAuthEnvName] = auth
	}
	return taskShape{Image: live.TaskImageFor(p), Env: env, Debug: p.Debug}, warnings, nil
}

// gitAuthEnvName lists the git hosts that get a credential rule, one
// "host<TAB>header" line each. The gateway only replaces a header the request
// carries, so the entrypoint gives git a placeholder of each.
const gitAuthEnvName = "MULTICA_GIT_AUTH"

func gitAuthEnv(p config.Profile, rules []*ateapipb.EgressRule) string {
	var lines []string
	for _, rule := range rules {
		hosts := rule.GetHttps().GetHostnames()
		headers := rule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(hosts) == 1 && len(headers) > 0 && slices.Contains(p.GitHosts, hosts[0]) {
			lines = append(lines, hosts[0]+"\t"+headers[0].GetHeader())
		}
	}
	return strings.Join(lines, "\n")
}

// buildTaskSpec constructs the Task the bridge creates. spec.env is exactly
// the projected task env (the image bakes the agent-server port), and
// spec.sessionId is the Multica entity ID so AX's session identity matches.
func (o *Orchestrator) buildTaskSpec(taskName string, task multicaclient.Task, shape taskShape, gwName string) *v1.Task {
	_, entityID, _ := taskNameFor(o.runtimeKey, task)
	envVars := make([]*v1.EnvVar, 0, len(shape.Env))
	for _, k := range slices.Sorted(maps.Keys(shape.Env)) {
		envVars = append(envVars, &v1.EnvVar{Name: k, Value: shape.Env[k]})
	}
	return &v1.Task{
		Metadata: &v1.ObjectMeta{Atespace: o.axAtespace(), Name: taskName, Labels: taskLabels(task, entityID)},
		Spec: &v1.TaskSpec{
			Profile: &v1.Profile{
				Image: shape.Image,
				Resources: &v1.ResourcesSpec{Limits: &v1.ResourceList{
					Cpu:    fmt.Sprintf("%dm", o.cfg.AX.TaskCPUMillis),
					Memory: fmt.Sprintf("%dMi", o.cfg.AX.TaskMemoryMB),
				}},
			},
			Commands:  []string{"/usr/local/bin/multica-agent-server"},
			Env:       envVars,
			SessionId: entityID,
			Gateway:   &v1.GatewayRef{Name: gwName},
			Debug:     shape.Debug,
		},
	}
}

// labelValueRegexp is the Kubernetes label value pattern (at most 63 chars).
var labelValueRegexp = regexp.MustCompile(`^([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?$`)

// taskLabels names the task's Multica entity so operators can find it; they
// are informational and outside the fingerprint. Invalid values are omitted.
func taskLabels(task multicaclient.Task, entityID string) map[string]string {
	kind, entityKey := task.Kind, "multica.io/task"
	switch task.Kind {
	case journal.RunKindChat:
		entityKey = "multica.io/chat-session"
	case journal.RunKindDoc:
		entityKey = "multica.io/doc"
	case journal.RunKindSquad, journal.RunKindQuickCreate, journal.RunKindAutopilot:
	default:
		kind, entityKey = journal.RunKindIssue, "multica.io/issue"
	}
	labels := map[string]string{}
	for k, v := range map[string]string{"multica.io/kind": kind, "multica.io/agent": task.AgentID, entityKey: entityID} {
		if v != "" && labelValueRegexp.MatchString(v) {
			labels[k] = v
		}
	}
	return labels
}

// ensureGateway idempotently provisions the task's gateway with exactly the
// derived rules. The gateway is named after its task so the task is its only
// writer. Get then Create or Update, retrying the two races: a Create losing
// to a concurrent creator, and an Update losing to a concurrent delete.
// Successful ensures are memoized per process by rules hash.
func (o *Orchestrator) ensureGateway(ctx context.Context, taskName string, rules []*ateapipb.EgressRule) (string, error) {
	if err := ax.ValidateTaskName(taskName); err != nil {
		return "", fmt.Errorf("orchestrator: invalid gateway name %q: %w", taskName, err)
	}

	hash := rulesHash(rules)
	o.gatewaysMu.Lock()
	seen, ok := o.gatewaysEnsured[taskName]
	o.gatewaysMu.Unlock()
	if ok && seen == hash {
		return taskName, nil
	}

	gw := &v1.Gateway{
		Metadata: &v1.ObjectMeta{Atespace: o.axAtespace(), Name: taskName},
		Spec:     &v1.GatewaySpec{Egress: rules},
	}
	for range 3 {
		existing, err := o.ax.GetGateway(ctx, o.axAtespace(), taskName)
		switch {
		case errors.Is(err, ax.ErrNotFound):
			_, err := o.ax.CreateGateway(ctx, gw)
			if errors.Is(err, ax.ErrAlreadyExists) {
				continue
			}
			if err != nil {
				return "", fmt.Errorf("orchestrator: create gateway %q: %w", taskName, err)
			}
		case err != nil:
			return "", fmt.Errorf("orchestrator: get gateway %q: %w", taskName, err)
		case !gatewayRulesEqual(existing.GetSpec().GetEgress(), rules):
			_, err := o.ax.UpdateGateway(ctx, gw)
			if errors.Is(err, ax.ErrNotFound) {
				continue
			}
			if err != nil {
				return "", fmt.Errorf("orchestrator: update gateway %q: %w", taskName, err)
			}
		}
		o.gatewaysMu.Lock()
		if o.gatewaysEnsured == nil {
			o.gatewaysEnsured = map[string]string{}
		}
		o.gatewaysEnsured[taskName] = hash
		o.gatewaysMu.Unlock()
		return taskName, nil
	}
	return "", fmt.Errorf("orchestrator: ensure gateway %q: create/update race did not settle", taskName)
}

// gatewayRulesEqual reports whether two rule sets are identical, order
// included: the derivation emits a deterministic order.
func gatewayRulesEqual(a, b []*ateapipb.EgressRule) bool {
	return slices.EqualFunc(a, b, func(x, y *ateapipb.EgressRule) bool { return proto.Equal(x, y) })
}

// rulesHash hashes the deterministic wire encoding of every rule, so two rule
// sets hash equal iff they are proto-equal in the same order.
func rulesHash(rules []*ateapipb.EgressRule) string {
	h := sha256.New()
	for _, rule := range rules {
		buf, err := proto.MarshalOptions{Deterministic: true}.Marshal(rule)
		if err != nil {
			// Unreachable for a plain data proto; stay deterministic anyway.
			buf = fmt.Appendf(nil, "%+v", rule)
		}
		writeField(h, buf)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// writeField writes one length-prefixed field into h.
func writeField(h hash.Hash, b []byte) {
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(b))))
	_, _ = h.Write(b)
}

// deriveGatewayRules resolves the credential references and derives the
// task gateway's egress rules. A git credential that is missing or still the
// setup placeholder yields a pass-through rule; any other credential read
// failure fails the claim.
func (o *Orchestrator) deriveGatewayRules(ctx context.Context, taskName, profileName string, p config.Profile, binding config.Binding, agentID string) ([]*ateapipb.EgressRule, error) {
	ns := o.cfg.Credentials.Namespace
	gitCreds := make(map[string]ax.SecretRef, len(p.GitHosts))
	for _, host := range p.GitHosts {
		if strings.TrimSpace(host) == "" {
			continue
		}
		auth := p.GitAuth[host]
		ref := kube.GitCredentialRef(ns, profileName, host).Override(auth.SecretName, auth.SecretKey)
		value, err := o.credentials.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key)
		switch {
		case err == nil && value != "" && value != kube.PlaceholderSecretValue:
			gitCreds[host] = ax.SecretRef(ref)
		case err == nil, errors.Is(err, kube.ErrNotFound), errors.Is(err, kube.ErrSecretKeyMissing):
			o.logger.Warn("no usable git credential for host; pass-through egress rule (public clones stay anonymous)",
				"task", taskName, "profile", profileName, "host", host)
		default:
			return nil, fmt.Errorf("orchestrator: check git credential for task %q host %q: %w", taskName, host, err)
		}
	}

	// A repeated binding host keeps its last declaration.
	agentCreds := make(map[string]ax.AgentCredential, len(binding.Credentials))
	for _, cred := range binding.Credentials {
		host := strings.ToLower(strings.TrimSpace(cred.Host))
		if host == "" {
			continue
		}
		agentCreds[host] = ax.AgentCredential{
			Header: cred.Header,
			Prefix: cred.Prefix,
			Secret: ax.SecretRef(kube.AgentCredentialRef(ns, agentID, host).Override(cred.SecretName, cred.SecretKey)),
		}
	}

	mcpCreds := make(map[string]ax.SecretRef, len(p.MCPAuth))
	for host, cred := range p.MCPAuth {
		mcpCreds[host] = ax.SecretRef(kube.MCPCredentialRef(ns, profileName, host).Override(cred.SecretName, cred.SecretKey))
	}

	rules, err := ax.DeriveGatewayRules(ax.RulesInput{
		Profile:             p,
		MulticaHost:         o.multicaEgressHost,
		MulticaPort:         o.multicaEgressPort,
		AgentCredentials:    agentCreds,
		GitCredentials:      gitCreds,
		ModelCredential:     ax.SecretRef(kube.ModelCredentialRef(ns, profileName)),
		TaskTokenCredential: ax.SecretRef(kube.TaskTokenCredentialRef(ns, taskName)),
		MCPCredentials:      mcpCreds,
	})
	if err != nil {
		return nil, fmt.Errorf("orchestrator: derive gateway rules for task %q (profile %q): %w", taskName, profileName, err)
	}
	return rules, nil
}

// runFingerprint hashes everything a created task bakes in and cannot change:
// the profile and repo plus the image, resource limits, the full task env and
// the derived gateway rules. A change to any of them replaces the task.
// web_tools is excluded: it reaches the harness per run.
func runFingerprint(profileName string, p config.Profile, cfg config.Config, shape taskShape, rules []*ateapipb.EgressRule, repos []multicaclient.Repo) string {
	p.WebTools = ""
	profileJSON, err := json.Marshal(p)
	if err != nil {
		profileJSON = []byte("{}")
	}
	base := sha256.New()
	for _, field := range [][]byte{[]byte(profileName), profileJSON, reposKey(repos)} {
		writeField(base, field)
	}
	h := sha256.New()
	writeField(h, []byte(shape.Image))
	writeField(h, fmt.Appendf(nil, "%d|%d", cfg.AX.TaskMemoryMB, cfg.AX.TaskCPUMillis))
	for _, k := range slices.Sorted(maps.Keys(shape.Env)) {
		writeField(h, []byte(k))
		writeField(h, []byte(shape.Env[k]))
	}
	writeField(h, []byte(rulesHash(rules)))
	return hex.EncodeToString(base.Sum(nil)) + "-" + hex.EncodeToString(h.Sum(nil))
}

// reposKey is a single repository's bare URL, the field's encoding before
// multi-repo support, so those tasks keep their fingerprint. Anything else is
// length-prefixed, which no URL can equal.
func reposKey(repos []multicaclient.Repo) []byte {
	if len(repos) == 1 && repos[0].Ref == "" {
		return []byte(repos[0].URL)
	}
	var key []byte
	for _, r := range repos {
		for _, field := range []string{r.URL, r.Ref} {
			key = binary.BigEndian.AppendUint64(key, uint64(len(field)))
			key = append(key, field...)
		}
	}
	return key
}

// usableRepos drops, with a notice each, the repositories of a multi-repo
// claim whose URL is invalid or has no directory name. A claim left with no
// repository fails, as does a single one with an invalid URL.
func usableRepos(repos []multicaclient.Repo) ([]multicaclient.Repo, []string, error) {
	if len(repos) == 1 {
		return repos, nil, validateRepoURL(repos[0].URL)
	}
	var kept []multicaclient.Repo
	var notices []string
	var firstErr error
	for _, repo := range repos {
		if err := validateRepoURL(repo.URL); err != nil {
			notices = append(notices, "a repository was skipped: "+strings.TrimPrefix(err.Error(), "orchestrator: "))
			firstErr = cmp.Or(firstErr, err)
			continue
		}
		if repo.Name == "" {
			notices = append(notices, fmt.Sprintf("repository %q was skipped: its URL has no usable directory name", repo.URL))
			continue
		}
		kept = append(kept, repo)
	}
	if len(repos) > 0 && len(kept) == 0 {
		return nil, nil, cmp.Or(firstErr, errors.New("orchestrator: no repository URL has a usable directory name"))
	}
	return kept, notices, nil
}

// validateRepoURL rejects a non-https repository URL before any durable write:
// the URL is interpolated into the clone command and the egress design is
// HTTPS-only. Userinfo is rejected because the URL is journaled and sent to
// the agent; git credentials come from egress rules. An empty URL is valid
// (repo-less chat and squad tasks).
func validateRepoURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("orchestrator: repository URL is not a valid https URL; this runtime clones over https only (SSH remotes are unsupported)")
	}
	// A token often sits in the username, which u.Redacted keeps.
	userinfo := u.User != nil
	u.User = nil
	if u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("orchestrator: repository URL %q is not a valid https URL; this runtime clones over https only (SSH remotes are unsupported)", u)
	}
	if userinfo {
		return fmt.Errorf("orchestrator: repository URL %q carries credentials; configure git credentials in the profile instead", u)
	}
	return nil
}
