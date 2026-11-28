//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/agentserver/fixture"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
)

// The TestRealMultica* tests run the bridge against the Multica server that
// .mise/tasks/kind-multica installs, reached through a loopback port-forward.
// They skip only when that instance is absent (INTEGRATION_MULTICA=0).

// multicaVerificationCode is kind-multica's MULTICA_DEV_VERIFICATION_CODE.
const multicaVerificationCode = "246810"

// multicaAccount is a user, a workspace it owns and a PAT for the bridge. One
// per test binary: send-code is rate limited per client IP.
type multicaAccount struct {
	jwt, workspaceID, pat string
}

var (
	accountMu sync.Mutex
	account   *multicaAccount
)

// multicaAPI calls the real Multica server as the account's user.
type multicaAPI struct {
	base string
	multicaAccount
}

// realMultica port-forwards the backend from kind-multica's state file and
// signs in, or skips when the instance is not installed.
func realMultica(t *testing.T, c *cluster) *multicaAPI {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".state", ".multica-backend"))
	if err != nil {
		t.Skip("no Multica instance (.state/.multica-backend missing); run `mise run kind-up` or `mise run kind-multica` without INTEGRATION_MULTICA=0")
	}
	namespace, service, ok := strings.Cut(strings.TrimSpace(string(raw)), "/")
	if !ok {
		t.Fatalf(".state/.multica-backend = %q, want <namespace>/<service>", raw)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	svc, err := c.client.CoreV1().Services(namespace).Get(ctx, service, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Multica service %s/%s: %v", namespace, service, err)
	}
	api := &multicaAPI{base: "http://127.0.0.1:" + c.forward(t, namespace, labels.Set(svc.Spec.Selector).String(), 8080)}

	accountMu.Lock()
	defer accountMu.Unlock()
	if account == nil {
		account = api.signUp(t)
	}
	api.multicaAccount = *account
	return api
}

func (m *multicaAPI) signUp(t *testing.T) *multicaAccount {
	t.Helper()
	suffix := randomSuffix(t)
	email := "it-" + suffix + "@example.com"
	m.call(t, http.MethodPost, "/auth/send-code", map[string]string{"email": email}, nil)
	var login struct {
		Token string `json:"token"`
	}
	m.call(t, http.MethodPost, "/auth/verify-code", map[string]string{"email": email, "code": multicaVerificationCode}, &login)
	m.jwt = login.Token
	var ws struct {
		ID string `json:"id"`
	}
	m.call(t, http.MethodPost, "/api/workspaces", map[string]string{"name": "Integration " + suffix, "slug": "it-" + suffix}, &ws)
	m.workspaceID = ws.ID
	var pat struct {
		Token string `json:"token"`
	}
	m.call(t, http.MethodPost, "/api/tokens", map[string]string{"name": "multica-ax integration"}, &pat)
	if login.Token == "" || ws.ID == "" || pat.Token == "" {
		t.Fatalf("sign-up returned jwt %t, workspace %q, pat %t", login.Token != "", ws.ID, pat.Token != "")
	}
	return &multicaAccount{jwt: login.Token, workspaceID: ws.ID, pat: pat.Token}
}

// call sends a JSON request as the user and decodes a 2xx response into out.
func (m *multicaAPI) call(t *testing.T, method, path string, body, out any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode %s %s: %v", method, path, err)
		}
		reader = bytes.NewReader(raw)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, m.base+path, reader)
	if err != nil {
		t.Fatalf("build %s %s: %v", method, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if m.jwt != "" {
		req.Header.Set("Authorization", "Bearer "+m.jwt)
	}
	if m.workspaceID != "" {
		req.Header.Set("X-Workspace-ID", m.workspaceID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode/100 != 2 {
		t.Fatalf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("decode %s %s: %v", method, path, err)
		}
	}
}

type multicaRuntime struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Provider    string `json:"provider"`
	RuntimeMode string `json:"runtime_mode"`
	Status      string `json:"status"`
}

func (m *multicaAPI) runtimes(t *testing.T) map[string]multicaRuntime {
	t.Helper()
	var list []multicaRuntime
	m.call(t, http.MethodGet, "/api/runtimes", nil, &list)
	byID := make(map[string]multicaRuntime, len(list))
	for _, rt := range list {
		byID[rt.ID] = rt
	}
	return byID
}

// registerBridge registers cfg's profiles as the bridge does at startup and
// deregisters them at cleanup, as it does on shutdown.
func (m *multicaAPI) registerBridge(t *testing.T, c *cluster, profiles map[string]config.Profile) (config.Config, multicaclient.Client, []multicaclient.RegisteredRuntime) {
	t.Helper()
	cfg := c.config()
	cfg.Multica.ServerURL = m.base
	cfg.Multica.Token = m.pat
	cfg.Multica.WorkspaceID = m.workspaceID
	// Its own daemon IDs, so tests sharing the workspace get their own runtimes.
	cfg.Multica.BridgeName = "it-" + randomSuffix(t)[:8]
	cfg.Endpoints = testEndpoints()
	cfg.Profiles = profiles
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mc, err := multicaclient.New(multicaclient.Settings{ServerURL: cfg.Multica.ServerURL, Token: cfg.Multica.Token, WorkspaceID: cfg.Multica.WorkspaceID}, nil).Register(ctx, cfg.Hosts())
	if err != nil {
		t.Fatalf("register runtimes: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = mc.Deregister(ctx)
	})
	return cfg, mc, mc.Runtimes()
}

type taskMessage struct {
	Type    string `json:"type"`
	Content string `json:"content"`
}

func claudeCodeProfile() config.Profile {
	return config.Profile{ModelEndpoints: []string{"anthropic"}, Harnesses: []string{agentapi.HarnessClaudeCode, agentapi.HarnessOpenCode}}
}

// TestRealMulticaRegistration checks that the bridge registers one cloud
// runtime per profile harness, named and typed after the harness, and online.
func TestRealMulticaRegistration(t *testing.T) {
	c := newCluster(t)
	api := realMultica(t, c)
	profiles := map[string]config.Profile{"oc": fixtureProfile(), "cc": claudeCodeProfile()}
	_, _, registered := api.registerBridge(t, c, profiles)
	if want := 3; len(registered) != want {
		t.Fatalf("registered %d runtimes, want %d", len(registered), want)
	}

	listed := api.runtimes(t)
	for _, r := range registered {
		got, ok := listed[r.ID]
		if !ok {
			t.Fatalf("runtime %s (profile %s, %s) is not in GET /api/runtimes", r.ID, r.Profile, r.Harness)
		}
		want := multicaRuntime{
			ID:          r.ID,
			Name:        config.HarnessLabel(r.Harness),
			Provider:    config.HarnessProvider(r.Harness),
			RuntimeMode: "cloud",
			Status:      "online",
		}
		if got != want {
			t.Fatalf("profile %s %s runtime = %+v, want %+v", r.Profile, r.Harness, got, want)
		}
	}
}

// TestRealMulticaDeregister checks that the shutdown deregistration takes the
// runtimes offline.
func TestRealMulticaDeregister(t *testing.T) {
	c := newCluster(t)
	api := realMultica(t, c)
	_, mc, registered := api.registerBridge(t, c, map[string]config.Profile{"oc": fixtureProfile(), "cc": claudeCodeProfile()})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := mc.Deregister(ctx); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	listed := api.runtimes(t)
	for _, r := range registered {
		if got := listed[r.ID].Status; got != "offline" {
			t.Fatalf("profile %s runtime status after deregister = %q, want offline", r.Profile, got)
		}
	}
}

// TestRealMulticaIssueRun assigns an issue to an agent on the bridge's
// runtime and lets the claim loop run it on the fixture image: the task
// completes with its transcript and usage recorded and the issue in review.
func TestRealMulticaIssueRun(t *testing.T) {
	c := newCluster(t)
	img := fixtureTaskImage(t, c)
	api := realMultica(t, c)
	cfg, mc, registered := api.registerBridge(t, c, map[string]config.Profile{"fixture": fixtureProfile()})
	cfg.AX.TaskImage, cfg.AX.TaskMemoryMB, cfg.AX.TaskCPUMillis = img.image, img.memoryMB, img.cpuMillis
	cfg.AgentServerPassword = fixturePassword

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	store, err := journal.NewSQLite(context.Background(), filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	// Providers are built on run goroutines, where t.Fatalf must not run.
	c.ensureRouterCertificate(t)
	axClient := c.axClient(ctx, t)
	orch := orchestrator.New(orchestrator.Deps{
		Store:       store,
		Multica:     mc,
		AX:          axClient,
		Credentials: kube.NewK8sCredentials(c.client),
		AgentFor: func(taskName string) (orchestrator.Agent, error) {
			return orchestrator.AgentClient(agentclient.New(c.actorClient(t, taskName, fixturePassword))), nil
		},
		Cfg: cfg,
	})

	var agent, issue struct {
		ID string `json:"id"`
	}
	api.call(t, http.MethodPost, "/api/agents", map[string]string{"name": "it-agent-" + randomSuffix(t)[:6], "runtime_id": registered[0].ID}, &agent)
	api.call(t, http.MethodPost, "/api/issues", map[string]string{
		"title":         "Integration issue",
		"description":   "Exercise the bridge against a real Multica server.",
		"status":        "todo",
		"assignee_type": "agent",
		"assignee_id":   agent.ID,
	}, &issue)
	// Named the way the orchestrator names it, so a failed run cannot leave the
	// task holding the only worker for later tests.
	taskName, _, err := orchestrator.TaskNameFor(identity.RuntimeKey(cfg.Multica.WorkspaceID, cfg.Multica.BridgeName), agentapi.HarnessOpenCode,
		multicaclient.Task{Kind: multicaclient.KindIssue, AgentID: agent.ID, IssueID: issue.ID})
	if err != nil {
		t.Fatalf("task name: %v", err)
	}
	deleteTaskLater(t, axClient, cfg.AX.Atespace, taskName)

	type handled struct {
		task multicaclient.Task
		err  error
	}
	done := make(chan handled, 1)
	loopCtx, stopLoops := context.WithCancel(ctx)
	var loops sync.WaitGroup
	loops.Go(func() { orch.HeartbeatLoop(loopCtx) })
	loops.Go(func() {
		_ = mc.ClaimLoop(loopCtx, multicaclient.ClaimHooks{Handle: func(ctx context.Context, task multicaclient.Task, release func()) {
			defer release()
			err := orch.HandleTask(ctx, task)
			select {
			case done <- handled{task, err}:
			default:
			}
		}})
	})
	// Registered after registerBridge's cleanup, so the loops stop before it
	// deregisters.
	t.Cleanup(func() { stopLoops(); loops.Wait() })

	var got handled
	select {
	case got = <-done:
	case <-ctx.Done():
		t.Fatalf("no task for issue %s was claimed and handled: %v", issue.ID, ctx.Err())
	}
	if got.err != nil {
		t.Fatalf("HandleTask: %v", got.err)
	}
	if got.task.IssueID != issue.ID || got.task.AgentID != agent.ID {
		t.Fatalf("claimed task for issue %s agent %s, want issue %s agent %s", got.task.IssueID, got.task.AgentID, issue.ID, agent.ID)
	}
	run, err := store.Run(ctx, got.task.TaskID)
	if err != nil {
		t.Fatalf("read run: %v", err)
	}
	if run.ActorName != taskName {
		t.Fatalf("run task = %q, want %q", run.ActorName, taskName)
	}
	if run.Status != "done" {
		t.Fatalf("run status = %q, want done", run.Status)
	}

	var tasks []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	api.call(t, http.MethodGet, "/api/issues/"+issue.ID+"/task-runs", nil, &tasks)
	if len(tasks) != 1 || tasks[0].ID != got.task.TaskID || tasks[0].Status != "completed" {
		t.Fatalf("issue task runs = %+v, want task %s completed", tasks, got.task.TaskID)
	}
	// The transcript the issue page shows.
	var messages []taskMessage
	api.call(t, http.MethodGet, "/api/tasks/"+got.task.TaskID+"/messages", nil, &messages)
	if !slices.ContainsFunc(messages, func(m taskMessage) bool { return strings.Contains(m.Content, fixture.Reply) }) {
		t.Fatalf("task messages = %+v, want the fixture reply", messages)
	}
	var usage struct {
		Input      int64 `json:"total_input_tokens"`
		Output     int64 `json:"total_output_tokens"`
		CacheRead  int64 `json:"total_cache_read_tokens"`
		CacheWrite int64 `json:"total_cache_write_tokens"`
	}
	api.call(t, http.MethodGet, "/api/issues/"+issue.ID+"/usage", nil, &usage)
	u := fixture.Usage
	if usage.Input != u.InputTokens || usage.Output != u.OutputTokens || usage.CacheRead != u.CacheReadTokens || usage.CacheWrite != u.CacheWriteTokens {
		t.Fatalf("issue usage = %+v, want the fixture's %d/%d/%d/%d", usage, u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens)
	}
	var after struct {
		Status string `json:"status"`
	}
	api.call(t, http.MethodGet, "/api/issues/"+issue.ID, nil, &after)
	if after.Status != "in_review" {
		t.Fatalf("issue status = %q, want in_review", after.Status)
	}
}
