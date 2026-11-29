//go:build integration

// Package integration runs the bridge against a real ax-server, atenet router
// and egress gateway on kind (see .mise/tasks/kind-up). Only the model and,
// outside the TestRealMultica* tests, the Multica server are fakes.
package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v1alpha1 "github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/agentserver/fixture"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
)

const (
	fixtureKey = "it-agent-server-key-0123456789abcdef"
	// fixturePAT guards the daemon routes; the task token guards /api/issues.
	fixturePAT = "integration-pat"
)

type taskImage struct {
	image     string
	memoryMB  int32
	cpuMillis int32
}

func fixtureTaskImage(t *testing.T, c *cluster) taskImage {
	t.Helper()
	if c.fixtureImage == "" {
		t.Skip("fixture image digest unknown; run `mise run kind-up` or set INTEGRATION_FIXTURE_IMAGE")
	}
	return taskImage{image: c.fixtureImage, memoryMB: 512, cpuMillis: 500}
}

func mockModelTaskImage(t *testing.T, c *cluster) taskImage {
	t.Helper()
	if c.opencodeMockModelImage == "" {
		t.Skip("opencode-mock-model image digest unknown; run `mise run kind-up` or set INTEGRATION_OPENCODE_MOCK_MODEL_IMAGE")
	}
	return taskImage{image: c.opencodeMockModelImage, memoryMB: 1024, cpuMillis: 1000}
}

// deleteTaskLater deletes the task and its gateway at cleanup. Neither delete
// is idempotent, so errors are ignored.
func deleteTaskLater(t *testing.T, client ax.Client, atespace, taskName string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = client.DeleteTask(ctx, atespace, taskName)
		_ = client.DeleteGateway(ctx, atespace, taskName)
	})
}

// directTask is a task the test creates itself, without the orchestrator.
type directTask struct {
	c    *cluster
	ctx  context.Context
	ax   ax.Client
	name string
}

func newDirectTask(t *testing.T, c *cluster, prefix string, timeout time.Duration) *directTask {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	d := &directTask{c: c, ctx: ctx, ax: c.axClient(ctx, t), name: "multica-it-" + prefix + "-" + randomSuffix(t)}
	deleteTaskLater(t, d.ax, c.atespace, d.name)
	return d
}

// createReady creates the per-task gateway (nil rules deny all egress) and the
// task, in the shape the orchestrator builds, and resumes it.
func (d *directTask) createReady(t *testing.T, img taskImage, rules []*ateapipb.EgressRule) {
	t.Helper()
	atespace := d.c.atespace
	gw := &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Atespace: atespace, Name: d.name},
		Spec:     &v1alpha1.GatewaySpec{Egress: rules},
	}
	if _, err := d.ax.CreateGateway(d.ctx, gw); err != nil {
		t.Fatalf("create gateway %s: %v", d.name, err)
	}

	spec := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: atespace, Name: d.name},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{
				Image: img.image,
				Resources: &v1alpha1.ResourcesSpec{Limits: &v1alpha1.ResourceList{
					Cpu:    fmt.Sprintf("%dm", img.cpuMillis),
					Memory: fmt.Sprintf("%dMi", img.memoryMB),
				}},
			},
			Commands:  []string{agentapi.ServerPath},
			Env:       []*v1alpha1.EnvVar{{Name: agentapi.TokenEnv, Value: d.c.taskToken(d.name)}},
			SessionId: d.name,
			Gateway:   &v1alpha1.GatewayRef{Name: d.name},
		},
	}
	if err := ax.ValidateTaskSpec(spec); err != nil {
		t.Fatalf("task spec: %v", err)
	}
	if _, err := d.ax.CreateTask(d.ctx, spec); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	waitForState(d.ctx, t, d.ax, atespace, d.name, "SUSPENDED", 60*time.Second)
	if _, err := d.ax.ResumeTask(d.ctx, atespace, d.name); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	waitForState(d.ctx, t, d.ax, atespace, d.name, "WORKING", 60*time.Second)
}

// runFixture is the wiring shared by the tests that drive HandleTask.
type runFixture struct {
	ctx           context.Context
	cfg           config.Config
	ax            ax.Client
	store         *journal.SQLStore
	multica       multicaclient.Client
	multicaServer *multicaFixture
	orch          *orchestrator.Orchestrator
	task          multicaclient.Task
	taskName      string
	cluster       *cluster
	agentFor      func(taskName string) (orchestrator.Agent, error)
}

// testEndpoints' models are ignored by the fixture harness.
func testEndpoints() map[string]config.ModelEndpoint {
	return map[string]config.ModelEndpoint{
		"fixture":   {Type: agentapi.EndpointAnthropic, BaseURL: "https://fixture-model.example.com", Models: []config.EndpointModel{{ID: "fixture-model"}}},
		"anthropic": {Type: agentapi.EndpointAnthropic, Models: []config.EndpointModel{{ID: "claude-sonnet-4-5"}}},
	}
}

// fixtureProfile's harness is moot: the fixture image always serves the fixture harness.
func fixtureProfile() config.Profile {
	return config.Profile{ModelEndpoints: []string{"fixture"}, Harnesses: []string{agentapi.HarnessOpenCode}, Agents: []string{"build"}}
}

// startRun wires an orchestrator over the real ax-server and a fake Multica
// server for an issue run named after suffix.
// customize, when set, adjusts the config before the orchestrator is built.
func startRun(t *testing.T, imageFor func(*testing.T, *cluster) taskImage, profileName string, profile config.Profile, suffix string, customize ...func(*config.Config)) *runFixture {
	t.Helper()
	// A fresh task name per run keeps reruns of the suite apart.
	suffix += "-" + randomSuffix(t)[:6]
	c := newCluster(t)
	img := imageFor(t, c)

	multicaServer := newMulticaFixture(t)
	cfg := c.config()
	// Loopback: the bridge reaches it directly and derives no egress rule.
	cfg.Multica.ServerURL = multicaServer.server.URL
	cfg.Multica.WorkspaceID = multicaServer.workspaceID
	cfg.AX.TaskImage = img.image
	cfg.AX.TaskMemoryMB = img.memoryMB
	cfg.AX.TaskCPUMillis = img.cpuMillis
	cfg.Endpoints = testEndpoints()
	cfg.Profiles = map[string]config.Profile{profileName: profile}
	cfg.AgentServerKey = fixtureKey
	for _, fn := range customize {
		fn(&cfg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), max(5*time.Minute, cfg.AX.RunDeadline+2*time.Minute))
	t.Cleanup(cancel)

	store, err := journal.NewSQLite(context.Background(), filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// Mint the router certificate here: agents are built on run goroutines,
	// where t.Fatalf must not run.
	c.ensureRouterCertificate(t)
	agentFor := func(taskName string) (orchestrator.Agent, error) {
		return orchestrator.AgentClient(agentclient.New(c.actorClient(t, taskName, c.taskToken(taskName)))), nil
	}
	multica, err := multicaclient.New(multicaclient.Settings{ServerURL: cfg.Multica.ServerURL, Token: cfg.Multica.Token, WorkspaceID: cfg.Multica.WorkspaceID}, nil).Register(ctx, cfg.Hosts())
	if err != nil {
		t.Fatalf("register runtime: %v", err)
	}
	axClient := c.axClient(ctx, t)
	orch := orchestrator.New(orchestrator.Deps{
		Store:       store,
		Multica:     multica,
		AX:          axClient,
		Credentials: kube.NewK8sCredentials(c.client),
		AgentFor:    agentFor,
		Cfg:         cfg,
	})

	task := multicaclient.Task{
		TaskID:            "task-" + suffix,
		RuntimeID:         multicaServer.runtimeID,
		WorkspaceID:       multicaServer.workspaceID,
		AgentID:           "agent-it",
		Kind:              multicaclient.KindIssue,
		IssueID:           "issue-" + suffix,
		IssueStatus:       "todo",
		IssueAssigneeType: "agent",
		IssueAssigneeID:   "agent-it",
		AuthToken:         multicaServer.taskToken,
	}
	taskName, _, err := orchestrator.TaskNameFor(identity.RuntimeKey(cfg.Multica.WorkspaceID, cfg.Multica.BridgeName), agentapi.HarnessOpenCode, task)
	if err != nil {
		t.Fatalf("derive task name: %v", err)
	}
	deleteTaskLater(t, axClient, cfg.AX.Atespace, taskName)

	return &runFixture{
		ctx:           ctx,
		cfg:           cfg,
		ax:            axClient,
		store:         store,
		multica:       multica,
		multicaServer: multicaServer,
		orch:          orch,
		task:          task,
		taskName:      taskName,
		cluster:       c,
		agentFor:      agentFor,
	}
}

// handle acks the claim like ClaimLoop does, then runs HandleTask.
func (rf *runFixture) handle(t *testing.T) error {
	t.Helper()
	if err := rf.multica.StartTask(rf.ctx, &rf.task); err != nil {
		t.Fatalf("StartTask: %v (multica calls: %s)", err, rf.multicaServer.summary())
	}
	return rf.orch.HandleTask(rf.ctx, rf.task)
}

func (rf *runFixture) run(t *testing.T) journal.Run {
	t.Helper()
	run, err := rf.store.Run(rf.ctx, rf.task.TaskID)
	if err != nil {
		t.Fatalf("read run: %v", err)
	}
	return run
}

// TestTaskLifecycle covers create, resume, the runner's readiness probe,
// suspend, resume and delete.
func TestTaskLifecycle(t *testing.T) {
	c := newCluster(t)
	img := fixtureTaskImage(t, c)
	d := newDirectTask(t, c, "lifecycle", 3*time.Minute)
	d.createReady(t, img, nil)

	probeReadyz(t, c, d.name, 60*time.Second)

	if _, err := d.ax.SuspendTask(d.ctx, c.atespace, d.name); err != nil {
		t.Fatalf("SuspendTask: %v", err)
	}
	waitForState(d.ctx, t, d.ax, c.atespace, d.name, "SUSPENDED", 60*time.Second)
	if _, err := d.ax.ResumeTask(d.ctx, c.atespace, d.name); err != nil {
		t.Fatalf("ResumeTask after suspend: %v", err)
	}
	waitForState(d.ctx, t, d.ax, c.atespace, d.name, "WORKING", 60*time.Second)
	if err := d.ax.DeleteTask(d.ctx, c.atespace, d.name); err != nil {
		t.Fatalf("DeleteTask: %v", err)
	}
	waitForState(d.ctx, t, d.ax, c.atespace, d.name, "NOTFOUND", 60*time.Second)
}

// probeReadyz polls the runner's /readyz through the router's regular ingress,
// the way ax-server checks readiness.
func probeReadyz(t *testing.T, c *cluster, taskName string, timeout time.Duration) {
	t.Helper()
	client := c.ingressClient(t)
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.ingressEndpoint+"/readyz", nil)
		if err != nil {
			cancel()
			t.Fatalf("build /readyz request: %v", err)
		}
		req.Header.Set("ate-target-actor", c.atespace+"/"+taskName)
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				cancel()
				return
			}
			last = fmt.Sprintf("HTTP %d", resp.StatusCode)
		} else {
			last = err.Error()
		}
		cancel()
		time.Sleep(time.Second)
	}
	t.Fatalf("runner /readyz for task %s not reachable through the regular ingress after %s: %s", taskName, timeout, last)
}

func TestEndToEndRun(t *testing.T) {
	profile := fixtureProfile()
	profile.AgentConfig = map[string]json.RawMessage{agentapi.HarnessOpenCode: json.RawMessage(`{"fixture":{"marker":"it"}}`)}
	var mcpURL string
	rf := startRun(t, fixtureTaskImage, "fixture", profile, "it", func(cfg *config.Config) {
		// An operator MCP server; the run only checks that the RunConfig
		// carries it, so the host is never dialed.
		mcpURL = "https://it-mcp.example.com/mcp"
		p := cfg.Profiles["fixture"]
		p.MCPServers = map[string]config.MCPServer{"it-mcp": {URL: mcpURL}}
		cfg.Profiles["fixture"] = p
	})
	m := rf.multicaServer

	if err := rf.handle(t); err != nil {
		t.Fatalf("HandleTask: %v (multica calls: %s)", err, m.summary())
	}
	run := rf.run(t)
	if run.Status != "done" {
		t.Fatalf("run status = %q, want done (multica calls: %s)", run.Status, m.summary())
	}
	if !strings.Contains(m.completeOutput(), fixture.Reply) {
		t.Fatalf("completion output = %q, want the fixture reply", m.completeOutput())
	}
	m.mu.Lock()
	reported := m.sessionID
	m.mu.Unlock()
	if reported == "" || reported != run.ProviderSessionID || m.callsFor("session") != 1 {
		t.Fatalf("reported session = %q (pins %d), want the run's %q pinned once", reported, m.callsFor("session"), run.ProviderSessionID)
	}
	if m.transcriptCount(fixture.Reply) == 0 {
		t.Fatalf("transcripts = %v, want the fixture reply", m.transcripts())
	}
	if got := m.callsFor("start"); got != 1 {
		t.Fatalf("/start calls = %d, want 1", got)
	}
	if got := m.callsFor("messages"); got < 1 {
		t.Fatalf("/messages calls = %d, want at least 1", got)
	}
	if got := m.statusSequence(); strings.Join(got, ",") != "in_progress,in_review" {
		t.Fatalf("issue status transitions = %v, want [in_progress in_review]", got)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)

	got := recordedRunConfig(t, rf)
	if mcp, ok := got.MCPServers["it-mcp"]; !ok || mcp.Type != "remote" || mcp.URL != mcpURL {
		t.Fatalf("recorded MCP servers = %+v, want it-mcp remote %s", got.MCPServers, mcpURL)
	}
	if len(got.SkillDirs) != 2 || !strings.HasSuffix(got.SkillDirs[0], "/sessions/"+run.ProviderSessionID+"/skills") || got.SkillDirs[1] != "/opt/multica/skills" {
		t.Fatalf("recorded skill dirs = %v, want [<state>/sessions/<session>/skills /opt/multica/skills]", got.SkillDirs)
	}
	if want := profile.AgentConfig[agentapi.HarnessOpenCode]; !jsonEqual(got.Settings, want) {
		t.Fatalf("recorded settings = %s, want the profile's agent_config %s", got.Settings, want)
	}
	if e := got.Endpoint; e == nil || e.Name != "fixture" || e.Model != "fixture-model" || e.BaseURL != "https://fixture-model.example.com" {
		t.Fatalf("recorded endpoint = %+v, want fixture/fixture-model", e)
	}
}

// TestQuickCreateRun drives a quick-create claim, which has no issue: the run
// must complete without reading or transitioning one. The fixture harness does
// not run the multica CLI, so the created issue itself is not exercised.
func TestQuickCreateRun(t *testing.T) {
	rf := startRun(t, fixtureTaskImage, "fixture", fixtureProfile(), "qc")
	m := rf.multicaServer
	rf.task.Kind = multicaclient.KindQuickCreate
	rf.task.IssueID, rf.task.IssueStatus = "", ""
	rf.task.QuickCreatePrompt = "the login button is broken"
	taskName, _, err := orchestrator.TaskNameFor(identity.RuntimeKey(rf.cfg.Multica.WorkspaceID, rf.cfg.Multica.BridgeName), agentapi.HarnessOpenCode, rf.task)
	if err != nil {
		t.Fatalf("derive task name: %v", err)
	}
	rf.taskName = taskName
	deleteTaskLater(t, rf.ax, rf.cfg.AX.Atespace, taskName)

	if err := rf.handle(t); err != nil {
		t.Fatalf("HandleTask: %v (multica calls: %s)", err, m.summary())
	}
	if run := rf.run(t); run.Status != "done" || run.Kind != multicaclient.KindQuickCreate || run.ActorName != taskName {
		t.Fatalf("run = %s/%s on %q, want done/quick-create on %q (multica calls: %s)", run.Status, run.Kind, run.ActorName, taskName, m.summary())
	}
	if !strings.Contains(m.completeOutput(), fixture.Reply) {
		t.Fatalf("completion output = %q, want the fixture reply", m.completeOutput())
	}
	if got := m.callsFor("get-issue"); got != 0 {
		t.Fatalf("issue reads = %d, want 0", got)
	}
	if got := m.statusSequence(); len(got) != 0 {
		t.Fatalf("issue status transitions = %v, want none", got)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, taskName, "SUSPENDED", 60*time.Second)
}

// TestRecreatedTaskStartsPromptly changes the task spec between two runs of
// one issue, so the second deletes the task and creates it again under the
// same name. AX before v0.4.0-rc.1 stalled such a task for ~200s.
func TestRecreatedTaskStartsPromptly(t *testing.T) {
	rf := startRun(t, fixtureTaskImage, "fixture", fixtureProfile(), "recreate")
	if err := rf.handle(t); err != nil {
		t.Fatalf("first HandleTask: %v (multica calls: %s)", err, rf.multicaServer.summary())
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)

	cfg := rf.cfg
	cfg.AX.TaskCPUMillis += 100
	orch := orchestrator.New(orchestrator.Deps{
		Store:       rf.store,
		Multica:     rf.multica,
		AX:          rf.ax,
		Credentials: kube.NewK8sCredentials(rf.cluster.client),
		AgentFor:    rf.agentFor,
		Cfg:         cfg,
	})
	task := rf.task
	task.TaskID = task.TaskID + "-2"
	if err := rf.multica.StartTask(rf.ctx, &task); err != nil {
		t.Fatalf("StartTask: %v", err)
	}
	start := time.Now()
	if err := orch.HandleTask(rf.ctx, task); err != nil {
		t.Fatalf("second HandleTask: %v (multica calls: %s)", err, rf.multicaServer.summary())
	}
	if run, err := rf.store.Run(rf.ctx, task.TaskID); err != nil || run.Status != "done" {
		t.Fatalf("second run status = %q (err %v), want done", run.Status, err)
	}
	if took := time.Since(start); took > 2*time.Minute {
		t.Fatalf("recreated task took %s, want well under the old ~200s stall", took)
	}
}

// recordedRunConfig resumes the suspended task, reattaches to the run's
// session and reads what the fixture harness recorded. Reattaching also
// proves the session survived the suspend.
func recordedRunConfig(t *testing.T, rf *runFixture) fixture.Record {
	t.Helper()
	run := rf.run(t)
	if _, err := rf.ax.ResumeTask(rf.ctx, rf.cfg.AX.Atespace, rf.taskName); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "WORKING", 60*time.Second)
	prov, err := rf.agentFor(rf.taskName)
	if err != nil {
		t.Fatalf("reach the agent server: %v", err)
	}
	sess := attachEventually(rf.ctx, t, prov, run.ProviderSessionID)
	defer func() { _ = sess.Close(rf.ctx) }()
	raw, err := sess.FileContent(rf.ctx, fixture.ConfigFile)
	if err != nil {
		t.Fatalf("read %s: %v", fixture.ConfigFile, err)
	}
	var cfg fixture.Record
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("decode %s: %v", fixture.ConfigFile, err)
	}
	return cfg
}

// attachEventually attaches to sessionID, retrying while the agent server
// starts after a resume. ErrSessionGone is final.
func attachEventually(ctx context.Context, t *testing.T, prov orchestrator.Agent, sessionID string) orchestrator.Session {
	t.Helper()
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(2 * time.Second) {
		sess, err := prov.Attach(ctx, sessionID)
		switch {
		case err == nil:
			return sess
		case errors.Is(err, agentclient.ErrSessionGone), time.Now().After(deadline):
			t.Fatalf("attach session %s: %v", sessionID, err)
		}
	}
}

func jsonEqual(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// TestEgressInjection asserts that a task's gateway injects a Secret's value
// into matching requests and that the value never reaches the sandbox.
func TestEgressInjection(t *testing.T) {
	c := newCluster(t)
	img := fixtureTaskImage(t, c)
	if err := reachable(c.egressURL); err != nil {
		t.Skipf("egress upstream %s is unreachable from the test host: %v (set INTEGRATION_EGRESS_URL)", c.egressURL, err)
	}
	d := newDirectTask(t, c, "egress", 5*time.Minute)

	secretValue := "it-egress-" + randomSuffix(t)
	secretName := "multica-it-egress-" + randomSuffix(t)
	creds := kube.NewK8sCredentials(c.client)
	if err := creds.EnsureSecret(d.ctx, c.credentialNamespace, secretName, "token", secretValue); err != nil {
		t.Fatalf("create egress test Secret: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = creds.DeleteSecret(ctx, c.credentialNamespace, secretName)
	})

	target, err := url.Parse(c.egressURL)
	if err != nil {
		t.Fatalf("parse INTEGRATION_EGRESS_URL: %v", err)
	}
	const header = "X-Egress-Test"
	d.createReady(t, img, []*ateapipb.EgressRule{{
		Https: &ateapipb.HttpsRule{
			Hostnames: []string{target.Hostname()},
			Effects: &ateapipb.HttpRuleEffects{
				ReplaceHeaders: []*ateapipb.CredentialHeader{{
					Header:        header,
					CredentialUri: egress.SecretRef{Namespace: c.credentialNamespace, Secret: secretName, Key: "token"}.URI(),
				}},
			},
		},
	}})

	// A fixture egress turn makes the request from inside the sandbox.
	prompt, err := json.Marshal(fixture.EgressRequest{URL: c.egressURL, Header: header, Needle: secretValue})
	if err != nil {
		t.Fatalf("encode egress request: %v", err)
	}
	prov := orchestrator.AgentClient(agentclient.New(c.actorClient(t, d.name, c.taskToken(d.name))))
	var sess orchestrator.Session
	deadline := time.Now().Add(60 * time.Second)
	var last string
	for ; time.Now().Before(deadline); time.Sleep(time.Second) {
		if sess == nil {
			// The agent server binds shortly after the task reports WORKING.
			if sess, err = prov.Start(d.ctx, agentapi.CreateSessionRequest{}); err != nil {
				last = err.Error()
				continue
			}
			// The fixture harness never calls the endpoint; a run config only needs one.
			endpoint := &agentapi.Endpoint{Name: "fixture", Type: agentapi.EndpointAnthropic, BaseURL: "https://fixture.invalid", AuthHeader: "x-api-key", Model: "fixture-model"}
			if err = sess.Configure(d.ctx, agentapi.RunConfig{Endpoint: endpoint}); err != nil {
				t.Fatalf("configure fixture session: %v", err)
			}
			t.Cleanup(func() { _ = sess.Close(context.Background()) })
		}
		reply, err := fixtureTurn(d.ctx, sess, fixture.EgressPrefix+string(prompt))
		if err != nil {
			last = err.Error()
			continue
		}
		var result fixture.EgressResult
		if err := json.Unmarshal([]byte(reply), &result); err != nil {
			last = fmt.Sprintf("invalid egress reply %q", reply)
			continue
		}
		if result.Error != "" {
			last = result.Error
			continue
		}
		if result.Status != http.StatusOK && result.Status != http.StatusNotFound {
			last = fmt.Sprintf("upstream status %d", result.Status)
			continue
		}
		if !strings.Contains(result.Body, secretValue) && !headerContains(result.Headers, header, secretValue) {
			t.Fatalf("egress response did not show the injected credential (status %d)", result.Status)
		}
		if result.Leaked {
			t.Fatalf("the real credential value was visible in the actor environment or workspace")
		}
		return
	}
	t.Fatalf("egress injection did not succeed before the deadline: %s", last)
}

// fixtureTurn runs one prompt to completion and returns the assistant reply.
func fixtureTurn(ctx context.Context, sess orchestrator.Session, prompt string) (string, error) {
	if err := sess.SendPrompt(ctx, rand.Text(), prompt); err != nil {
		return "", err
	}
	if err := sess.WaitIdle(ctx); err != nil {
		return "", err
	}
	info, err := sess.Info(ctx)
	if err != nil {
		return "", err
	}
	if end := info.Turn.End; end.Kind == agentapi.EventTurnEnd && end.Text != "" {
		return end.Text, nil
	}
	return "", errors.New("the turn produced no reply")
}

// TestActorServerRejectsWrongToken checks the agent server's Basic auth
// through the CONNECT tunnel: a wrong token gets 401, the right one reaches
// the handler (404 for an unknown session).
func TestActorServerRejectsWrongToken(t *testing.T) {
	c := newCluster(t)
	img := fixtureTaskImage(t, c)
	d := newDirectTask(t, c, "auth", 3*time.Minute)
	d.createReady(t, img, nil)
	// The router certificate file must outlive the subtests.
	c.ensureRouterCertificate(t)

	for _, attempt := range []struct {
		name       string
		token      string
		wantStatus int
	}{
		{"wrong token", c.taskToken(d.name) + "-wrong", http.StatusUnauthorized},
		{"correct token", c.taskToken(d.name), http.StatusNotFound},
	} {
		t.Run(attempt.name, func(t *testing.T) {
			client := c.actorClient(t, d.name, attempt.token)
			req, err := http.NewRequestWithContext(d.ctx, http.MethodGet, "/v1/sessions/does-not-exist", nil)
			if err != nil {
				t.Fatalf("build actor request: %v", err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("actor request: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != attempt.wantStatus {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
				t.Fatalf("actor route with %s: HTTP %d, want %d (body: %s)",
					attempt.name, resp.StatusCode, attempt.wantStatus, strings.TrimSpace(string(body)))
			}
			if attempt.wantStatus == http.StatusUnauthorized {
				if www := resp.Header.Get("WWW-Authenticate"); !strings.HasPrefix(www, `Basic realm="agent-server"`) {
					t.Fatalf("WWW-Authenticate = %q, want the agent server's Basic challenge", www)
				}
			}
		})
	}
}

// waitForState polls until the task reports want ("WORKING", "SUSPENDED", ...)
// or, for "NOTFOUND", until it is gone.
func waitForState(ctx context.Context, t *testing.T, client ax.Client, atespace, name, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for time.Now().Before(deadline) {
		task, err := client.GetTask(ctx, atespace, name)
		switch {
		case errors.Is(err, ax.ErrNotFound):
			last = "NOTFOUND"
		case err != nil:
			t.Fatalf("GetTask(%s): %v", name, err)
		default:
			last = strings.TrimPrefix(task.GetStatus().GetState().String(), "TASK_STATE_")
		}
		if last == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("task %s state = %q after %s, want %q", name, last, timeout, want)
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("generate suffix: %v", err)
	}
	return hex.EncodeToString(raw[:])
}

func reachable(target string) error {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(target)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func headerContains(headers map[string][]string, name, value string) bool {
	for key, values := range headers {
		if strings.EqualFold(key, name) && slices.ContainsFunc(values, func(v string) bool { return strings.Contains(v, value) }) {
			return true
		}
	}
	return false
}

// multicaFixture serves the Multica routes one HandleTask run uses.
type multicaFixture struct {
	server      *httptest.Server
	runtimeID   string
	workspaceID string
	issueID     string
	taskToken   string

	mu            sync.Mutex
	calls         map[string]int
	statuses      []string
	output        string
	sessionID     string
	transcriptLog []multicaclient.TranscriptMessage
	issueStatus   string
	revision      int64
}

func newMulticaFixture(t *testing.T) *multicaFixture {
	t.Helper()
	m := &multicaFixture{
		runtimeID:   "runtime-it",
		workspaceID: "workspace-it",
		issueID:     "issue-it",
		taskToken:   "mat-integration-task-token",
		calls:       map[string]int{},
		issueStatus: "todo",
		revision:    1,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/daemon/register", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Runtimes []struct {
				Type string `json:"type"`
			} `json:"runtimes"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || len(body.Runtimes) != 1 {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		writeFixtureJSON(w, map[string]any{"runtimes": []any{map[string]any{"id": m.runtimeID, "provider": body.Runtimes[0].Type}}})
	})
	mux.HandleFunc("GET /api/daemon/tasks/{id}/status", func(w http.ResponseWriter, _ *http.Request) {
		writeFixtureJSON(w, map[string]any{"status": "running"})
	})
	mux.HandleFunc("POST /api/daemon/tasks/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		action := r.PathValue("action")
		var body struct {
			Messages  []multicaclient.TranscriptMessage `json:"messages"`
			Output    string                            `json:"output"`
			SessionID string                            `json:"session_id"`
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body)
		m.mu.Lock()
		m.calls[action]++
		switch action {
		case "messages":
			m.transcriptLog = append(m.transcriptLog, body.Messages...)
		case "complete":
			m.output = body.Output
			m.sessionID = body.SessionID
		}
		m.mu.Unlock()
		writeFixtureJSON(w, map[string]any{})
	})
	mux.HandleFunc("GET /api/issues/{id}", func(w http.ResponseWriter, _ *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.calls["get-issue"]++
		writeFixtureJSON(w, map[string]any{
			"id":          m.issueID,
			"title":       "Integration fixture issue",
			"description": "Exercise the orchestrator end to end.",
			"status":      m.issueStatus,
			"revision":    m.revision,
			"attachments": []any{},
		})
	})
	mux.HandleFunc("PUT /api/issues/{id}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Status           string `json:"status"`
			ExpectedRevision int64  `json:"expected_revision"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if body.ExpectedRevision != m.revision {
			http.Error(w, "revision conflict", http.StatusConflict)
			return
		}
		// Like the real server, a status change bumps the revision.
		if body.Status != m.issueStatus {
			m.revision++
		}
		m.issueStatus = body.Status
		m.statuses = append(m.statuses, body.Status)
		writeFixtureJSON(w, map[string]any{"id": m.issueID, "status": m.issueStatus, "revision": m.revision})
	})

	m.server = httptest.NewServer(m.requireAuth(mux))
	t.Cleanup(m.server.Close)
	return m
}

// requireAuth mirrors the real server: the PAT guards the daemon routes and
// the task-scoped token guards the task routes.
func (m *multicaFixture) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expected := fixturePAT
		for _, prefix := range []string{"/api/issues", "/api/attachments", "/api/upload-file"} {
			if strings.HasPrefix(r.URL.Path, prefix) {
				expected = m.taskToken
				break
			}
		}
		if r.Header.Get("Authorization") != "Bearer "+expected {
			w.Header().Set("WWW-Authenticate", `Bearer realm="multica"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (m *multicaFixture) callsFor(action string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[action]
}

func (m *multicaFixture) statusSequence() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.statuses)
}

func (m *multicaFixture) completeOutput() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.output
}

func (m *multicaFixture) transcripts() []multicaclient.TranscriptMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.transcriptLog)
}

func (m *multicaFixture) transcriptCount(text string) int {
	count := 0
	for _, message := range m.transcripts() {
		if strings.Contains(message.Content, text) {
			count++
		}
	}
	return count
}

func (m *multicaFixture) transcriptHasType(msgType string) bool {
	return slices.ContainsFunc(m.transcripts(), func(msg multicaclient.TranscriptMessage) bool { return msg.Type == msgType })
}

func (m *multicaFixture) summary() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	parts := make([]string, 0, len(m.calls))
	for action, count := range m.calls {
		parts = append(parts, fmt.Sprintf("%s=%d", action, count))
	}
	return strings.Join(parts, " ")
}

func writeFixtureJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}
