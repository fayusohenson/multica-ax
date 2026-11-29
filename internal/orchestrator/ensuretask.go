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
	"log/slog"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/gateway"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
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

func isCrashedTask(t *v1.Task) bool {
	return t.GetStatus().GetState() == v1.TaskState_TASK_STATE_FAILED && readyReason(t) == v1.ReasonSandboxCrashed
}

func readyReason(t *v1.Task) string {
	for _, c := range t.GetStatus().GetConditions() {
		if c.GetType() == v1.ConditionReady {
			return c.GetReason()
		}
	}
	return ""
}

// TaskNameFor derives the deterministic AX task name and the entity ID it is
// named after (see kindPolicy). Every task is also per harness, so rebinding
// an agent to another harness keeps each harness's workspace. Invalid server
// data is rejected, never sanitized, because the name is the continuity key.
func TaskNameFor(runtimeKey, harness string, task multicaclient.Task) (string, string, error) {
	if harness == "" {
		return "", "", errors.New("orchestrator: task name needs a harness")
	}
	k, ok := kinds[task.Kind]
	if !ok {
		return "", "", fmt.Errorf("orchestrator: unknown task kind %q", task.Kind)
	}
	entityID := k.entityID(task)
	nameID := harness + "-" + entityID
	if k.perAgent {
		nameID = task.AgentID + "-" + nameID
	}
	name, err := ax.TaskName(runtimeKey, k.entity, nameID)
	if err != nil {
		return "", "", fmt.Errorf("orchestrator: invalid task name for entity %s/%q: %w", k.entity, nameID, err)
	}
	return name, entityID, nil
}

// ensureTask makes the run's task (r.ActorName) and session ready. fresh
// reports whether the workspace needs a bootstrap: the task was (re)created,
// or the run could not re-attach a journaled session and started a new one,
// which leaves the workspace's provenance unknown.
func (o *Orchestrator) ensureTask(ctx context.Context, r *journal.Run, task multicaclient.Task, rs runSpec, spec taskSpec) (Session, bool, error) {
	taskName := r.ActorName
	fresh, working, err := o.ensureAXTask(ctx, r, task, spec)
	if err != nil {
		return nil, false, err
	}

	agent, err := o.agentFor(taskName)
	if err != nil {
		return nil, false, fmt.Errorf("orchestrator: agent server of task %q: %w", taskName, err)
	}
	req := sessionRequest(rs)

	sess, fresh, err := o.openSession(ctx, agent, req, r.ProviderSessionID, taskName, fresh)
	if err != nil && working && ctx.Err() == nil {
		// An exited agent server leaves its task WORKING, as AX does not watch
		// the command; a suspend and cold resume restarts it on the same disk.
		o.logger.Warn("agent server of a working task is unreachable; restarting the task", "task", taskName, "error", err)
		if _, err := o.ax.SuspendTask(ctx, o.axAtespace(), taskName); err != nil {
			return nil, false, fmt.Errorf("orchestrator: suspend task %q to restart it: %w", taskName, err)
		}
		if fresh, _, err = o.ensureAXTask(ctx, r, task, spec); err != nil {
			return nil, false, err
		}
		sess, fresh, err = o.openSession(ctx, agent, req, r.ProviderSessionID, taskName, fresh)
	}
	if err != nil {
		return nil, false, err
	}

	sessionID := sess.SessionID()
	if err := o.update(ctx, r, func(rr *journal.Run) error {
		rr.Fingerprint = spec.fingerprint
		rr.ProviderSessionID = sessionID
		return nil
	}); err != nil {
		return nil, false, fmt.Errorf("orchestrator: persist task state: %w", err)
	}

	if err := o.store.TouchActor(ctx, taskName, time.Now().UTC()); err != nil {
		return nil, false, fmt.Errorf("orchestrator: touch task activity: %w", err)
	}
	return sess, fresh, nil
}

// openSession attaches the journaled session, or starts a new one, and
// reports whether the workspace must be treated as fresh.
func (o *Orchestrator) openSession(ctx context.Context, agent Agent, req agentapi.CreateSessionRequest, sessionID, taskName string, fresh bool) (Session, bool, error) {
	if !fresh && sessionID != "" {
		sess, err := o.attachWithRetry(ctx, agent, sessionID)
		if err == nil {
			return sess, false, nil
		}
		if !errors.Is(err, agentclient.ErrSessionGone) {
			return nil, false, fmt.Errorf("orchestrator: attach provider session: %w", err)
		}
	}
	var sess Session
	var err error
	if fresh {
		sess, err = o.startOnNewTask(ctx, agent, req, taskName)
	} else {
		sess, err = o.startWithRetry(ctx, agent, req)
	}
	if err != nil {
		return nil, false, fmt.Errorf("orchestrator: start provider session: %w", err)
	}
	return sess, true, nil
}

// ensureAXTask reconciles the AX task's lifecycle state and reports whether
// the caller must treat the workspace as fresh, and whether the task was
// already WORKING.
func (o *Orchestrator) ensureAXTask(ctx context.Context, r *journal.Run, task multicaclient.Task, spec taskSpec) (fresh, working bool, err error) {
	taskName := r.ActorName
	t, err := o.ax.GetTask(ctx, o.axAtespace(), taskName)
	if errors.Is(err, ax.ErrNotFound) {
		return true, false, o.createAndResumeTask(ctx, taskName, task, spec)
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
	case kindOf(r.Kind).perRun:
	case state == v1.TaskState_TASK_STATE_SUSPENDED || state == v1.TaskState_TASK_STATE_WORKING || isProvisioningFailure(t):
		// A task bakes in its whole runtime shape (the fingerprint, including
		// the gateway rules), so any drift means it must be replaced.
		if r.Fingerprint == "" || r.Fingerprint != spec.fingerprint || !hasEnv(t, agentapi.TokenEnv, spec.env[agentapi.TokenEnv]) {
			break
		}
		// A missing gateway is one cause AX reports as a provisioning failure,
		// so check it against AX rather than the memo.
		if isProvisioningFailure(t) {
			o.gatewaysMu.Lock()
			delete(o.gatewaysEnsured, taskName)
			o.gatewaysMu.Unlock()
			if err := o.ensureGateway(ctx, taskName, spec.gw.Rules); err != nil {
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
	return true, false, o.createAndResumeTask(ctx, taskName, task, spec)
}

// hasEnv reports whether the live task carries name=want.
func hasEnv(t *v1.Task, name, want string) bool {
	for _, e := range t.GetSpec().GetEnv() {
		if e.GetName() == name {
			return e.GetValue() == want
		}
	}
	return false
}

func (o *Orchestrator) axAtespace() string { return o.cfg.AX.Atespace }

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

// createAndResumeTask ensures the task's gateway (AX rejects binding a missing
// one), creates the task and resumes it.
func (o *Orchestrator) createAndResumeTask(ctx context.Context, taskName string, task multicaclient.Task, spec taskSpec) error {
	if err := o.ensureGateway(ctx, taskName, spec.gw.Rules); err != nil {
		return err
	}
	t := o.buildTask(taskName, task, spec)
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

// taskSpec is everything a created task bakes in; fingerprint hashes the
// rest, so any change to it replaces the task.
type taskSpec struct {
	gw          gateway.Derived
	image       string
	env         map[string]string
	debug       bool
	cpuMillis   int32
	memoryMB    int32
	fingerprint string
}

// taskSpecFor derives the task a run on profileName's harness needs. A
// derivation error must fail the run: an under-derived rule set would
// silently deny-all (or over-allow) the task.
func (o *Orchestrator) taskSpecFor(ctx context.Context, live config.Config, taskName, profileName, harness, agentID string, repos []multicaclient.Repo) (taskSpec, error) {
	p, ok := live.Profiles[profileName]
	if !ok {
		return taskSpec{}, fmt.Errorf("orchestrator: profile %q is not configured", profileName)
	}
	gw, err := o.deriveGateway(ctx, live, taskName, profileName, live.Bindings[agentID], agentID)
	if err != nil {
		return taskSpec{}, err
	}
	env, err := actorTaskEnv(live, taskName, profileName, harness)
	if err != nil {
		return taskSpec{}, fmt.Errorf("orchestrator: project task env: %w", err)
	}
	if len(gw.GitAuth) > 0 {
		lines := make([]string, len(gw.GitAuth))
		for i, a := range gw.GitAuth {
			lines[i] = a.Host + "\t" + a.Header
		}
		env[agentapi.GitAuthEnv] = strings.Join(lines, "\n")
	}
	spec := taskSpec{
		gw: gw, image: live.TaskImageFor(p), env: env, debug: p.Debug,
		cpuMillis: live.AX.TaskCPUMillis, memoryMB: live.AX.TaskMemoryMB,
	}
	spec.fingerprint = runFingerprint(profileName, harness, p, spec, repos)
	return spec, nil
}

// actorTaskEnv builds an AX Task's spec.env for one harness of a profile.
// Model routing travels per run. No credential other than the task's own
// agent server token ever enters the env; the gateway replaces the placeholders.
func actorTaskEnv(cfg config.Config, taskName, profile, harness string) (map[string]string, error) {
	if _, ok := cfg.Profiles[profile]; !ok {
		return nil, fmt.Errorf("unknown profile %q", profile)
	}
	if !slices.Contains(cfg.ProfileHarnesses(profile), harness) {
		return nil, fmt.Errorf("profile %q does not run harness %q", profile, harness)
	}
	env := map[string]string{agentapi.HarnessEnv: harness, agentapi.TokenEnv: agentapi.TaskToken(cfg.AgentServerKey, cfg.AX.Atespace, taskName)}
	if cfg.Multica.ServerURL != "" {
		env[config.EnvServerURL] = cfg.Multica.ServerURL
		env[config.EnvToken] = agentapi.CredentialPlaceholder
	}
	return env, nil
}

// buildTask constructs the Task the bridge creates, bound to its same-named
// gateway. spec.env is exactly the projected task env (the image bakes the
// agent-server port), and spec.sessionId is the Multica entity ID so AX's
// session identity matches.
func (o *Orchestrator) buildTask(taskName string, task multicaclient.Task, spec taskSpec) *v1.Task {
	envVars := make([]*v1.EnvVar, 0, len(spec.env))
	for _, k := range slices.Sorted(maps.Keys(spec.env)) {
		envVars = append(envVars, &v1.EnvVar{Name: k, Value: spec.env[k]})
	}
	return &v1.Task{
		Metadata: &v1.ObjectMeta{Atespace: o.axAtespace(), Name: taskName, Labels: taskLabels(task)},
		Spec: &v1.TaskSpec{
			Profile: &v1.Profile{
				Image: spec.image,
				Resources: &v1.ResourcesSpec{Limits: &v1.ResourceList{
					Cpu:    fmt.Sprintf("%dm", spec.cpuMillis),
					Memory: fmt.Sprintf("%dMi", spec.memoryMB),
				}},
			},
			Commands:  []string{agentapi.ServerPath},
			Env:       envVars,
			SessionId: kindOf(task.Kind).entityID(task),
			Gateway:   &v1.GatewayRef{Name: taskName},
			Debug:     spec.debug,
		},
	}
}

// labelValueRegexp is the Kubernetes label value pattern (at most 63 chars).
var labelValueRegexp = regexp.MustCompile(`^([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?$`)

// taskLabels names the task's Multica entity so operators can find it; they
// are informational and outside the fingerprint. Invalid values are omitted.
func taskLabels(task multicaclient.Task) map[string]string {
	k := kindOf(task.Kind)
	labels := map[string]string{}
	for key, v := range map[string]string{"multica.io/kind": k.entity, "multica.io/agent": task.AgentID, k.labelKey: k.entityID(task)} {
		if v != "" && labelValueRegexp.MatchString(v) {
			labels[key] = v
		}
	}
	return labels
}

// ensureGateway idempotently provisions the task's gateway with exactly the
// derived rules. The gateway is named after its task, and only a holder of
// the task's lock writes either, so Get then Create or Update cannot race.
// Successful ensures are memoized per process by rules hash.
func (o *Orchestrator) ensureGateway(ctx context.Context, taskName string, rules []*ateapipb.EgressRule) error {
	hash := rulesHash(rules)
	o.gatewaysMu.Lock()
	seen, ok := o.gatewaysEnsured[taskName]
	o.gatewaysMu.Unlock()
	if ok && seen == hash {
		return nil
	}

	gw := &v1.Gateway{
		Metadata: &v1.ObjectMeta{Atespace: o.axAtespace(), Name: taskName},
		Spec:     &v1.GatewaySpec{Egress: rules},
	}
	existing, err := o.ax.GetGateway(ctx, o.axAtespace(), taskName)
	switch {
	case errors.Is(err, ax.ErrNotFound):
		if _, err := o.ax.CreateGateway(ctx, gw); err != nil {
			return fmt.Errorf("orchestrator: create gateway %q: %w", taskName, err)
		}
	case err != nil:
		return fmt.Errorf("orchestrator: get gateway %q: %w", taskName, err)
	case !gatewayRulesEqual(existing.GetSpec().GetEgress(), rules):
		if _, err := o.ax.UpdateGateway(ctx, gw); err != nil {
			return fmt.Errorf("orchestrator: update gateway %q: %w", taskName, err)
		}
	}
	o.gatewaysMu.Lock()
	if o.gatewaysEnsured == nil {
		o.gatewaysEnsured = map[string]string{}
	}
	o.gatewaysEnsured[taskName] = hash
	o.gatewaysMu.Unlock()
	return nil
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

func writeField(h hash.Hash, b []byte) {
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(b))))
	_, _ = h.Write(b)
}

// deriveGateway resolves the credential references and derives the task
// gateway's egress. An unusable git credential (missing,
// placeholder, or not opened to this bridge) yields a pass-through rule; any
// other credential failure fails the claim. Every profile endpoint gets a rule
// so runs can switch endpoints without replacing the task.
func (o *Orchestrator) deriveGateway(ctx context.Context, live config.Config, taskName, profileName string, binding config.Binding, agentID string) (gateway.Derived, error) {
	bridgeNS := o.cfg.BridgeNamespace
	in := live.GatewayInput(profileName)
	in.TaskToken = config.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, taskName)
	for _, host := range in.GitHosts {
		cred, ok := in.GitCredentials[host]
		if !ok {
			continue
		}
		ref := cred.Secret
		value, annotations, err := o.credentials.GetSecretWithAnnotations(ctx, ref.Namespace, ref.Secret, ref.Key)
		switch {
		case err == nil && bridgeNS != "" && !kube.SecretAllows(annotations, bridgeNS, host):
			o.logger.Warn("git credential Secret is not opened to this bridge's namespace and host; pass-through egress rule",
				"task", taskName, "profile", profileName, "host", host, "secret", ref.Secret,
				"annotations", kube.AllowedNamespacesAnnotation+", "+kube.AllowedHostsAnnotation)
			delete(in.GitCredentials, host)
		case err == nil && value != "" && value != kube.PlaceholderSecretValue:
		case err == nil, errors.Is(err, kube.ErrNotFound), errors.Is(err, kube.ErrSecretKeyMissing):
			// An unset secretRef passes through by design; only a configured one is a fault.
			level := slog.LevelDebug
			if live.Profiles[profileName].GitAuth[host].SecretName != "" {
				level = slog.LevelWarn
			}
			o.logger.Log(ctx, level, "no usable git credential for host; pass-through egress rule (public clones stay anonymous)",
				"task", taskName, "profile", profileName, "host", host)
			delete(in.GitCredentials, host)
		default:
			return gateway.Derived{}, fmt.Errorf("orchestrator: check git credential for task %q host %q: %w", taskName, host, err)
		}
	}
	// A repeated binding host keeps its last declaration.
	for _, s := range config.BindingSecrets(o.cfg.Credentials.Namespace, agentID, binding) {
		in.AgentCredentials[s.Source] = s.Credential
	}

	gw, err := gateway.Derive(in)
	if err != nil {
		return gateway.Derived{}, fmt.Errorf("orchestrator: derive gateway rules for task %q (profile %q): %w", taskName, profileName, err)
	}
	if err := o.checkSharedCredentials(ctx, gw.Rules, in.TaskToken); err != nil {
		return gateway.Derived{}, fmt.Errorf("orchestrator: gateway rules for task %q (profile %q): %w", taskName, profileName, err)
	}
	return gw, nil
}

// checkSharedCredentials requires, in a shared credential namespace, every
// injected Secret except the bridge-written task token to opt in to this
// bridge and each host of its rule.
func (o *Orchestrator) checkSharedCredentials(ctx context.Context, rules []*ateapipb.EgressRule, taskToken egress.SecretRef) error {
	bridgeNS := o.cfg.BridgeNamespace
	if bridgeNS == "" {
		return nil
	}
	annotations := map[egress.SecretRef]map[string]string{}
	for _, rule := range rules {
		for _, uri := range egress.RuleCredentialURIs(rule) {
			ref, err := egress.ParseSecretURI(uri)
			if err != nil {
				return err
			}
			if ref == taskToken {
				continue
			}
			a, ok := annotations[ref]
			if !ok {
				_, a, err = o.credentials.GetSecretWithAnnotations(ctx, ref.Namespace, ref.Secret, ref.Key)
				if err != nil {
					return fmt.Errorf("check credential Secret %s/%s: %w", ref.Namespace, ref.Secret, err)
				}
				annotations[ref] = a
			}
			for _, host := range egress.RuleHostnames(rule) {
				if !kube.SecretAllows(a, bridgeNS, host) {
					return fmt.Errorf("credential Secret %s/%s is not opened to namespace %q and host %q: the shared credential namespace requires the %s and %s annotations",
						ref.Namespace, ref.Secret, bridgeNS, host, kube.AllowedNamespacesAnnotation, kube.AllowedHostsAnnotation)
				}
			}
		}
	}
	return nil
}

// runFingerprint hashes everything a created task bakes in and cannot change:
// the profile's task shape, harness, repos, image, resource limits, task env
// and gateway rules.
func runFingerprint(profileName, harness string, p config.Profile, spec taskSpec, repos []multicaclient.Repo) string {
	profileJSON, err := json.Marshal(p.TaskShape(harness))
	if err != nil {
		profileJSON = []byte("{}")
	}
	base := sha256.New()
	for _, field := range [][]byte{[]byte(profileName), []byte(harness), profileJSON, reposKey(repos)} {
		writeField(base, field)
	}
	h := sha256.New()
	writeField(h, []byte(spec.image))
	writeField(h, fmt.Appendf(nil, "%d|%d", spec.memoryMB, spec.cpuMillis))
	for _, k := range slices.Sorted(maps.Keys(spec.env)) {
		if k == agentapi.TokenEnv {
			// The fingerprint is journaled, so it must hold nothing derived
			// from the key; ensureAXTask checks the token against the live task.
			continue
		}
		writeField(h, []byte(k))
		writeField(h, []byte(spec.env[k]))
	}
	writeField(h, []byte(rulesHash(spec.gw.Rules)))
	return hex.EncodeToString(base.Sum(nil)) + "-" + hex.EncodeToString(h.Sum(nil))
}

// reposKey length-prefixes each repository's URL and ref.
func reposKey(repos []multicaclient.Repo) []byte {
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
// the egress design is HTTPS-only. Userinfo is rejected because the URL is journaled and sent to
// the agent; git credentials come from egress rules.
func validateRepoURL(raw string) error {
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
