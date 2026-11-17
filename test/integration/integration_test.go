//go:build integration

// Copyright 2026 The Multica Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/orchestrator"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/provider/opencode"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// Baked into the fixture template so the suite exercises the Basic-auth path.
const fixturePassword = "it-opencode-password"

// fixturePAT is the workspace PAT every suite config carries; the daemon
// fixture enforces it on the daemon-control surface (internal/multicaclient
// sends `Authorization: Bearer <cfg.Multica.Token>` there). The task-scoped
// token (multicaFixture.taskToken) governs /api/issues, exactly like the real
// daemon: issueDo refuses the PAT there.
const fixturePAT = "integration-pat"

// digestPrefix returns the first 8 hex characters of an image's sha256 digest,
// or the truncated reference itself when no digest is present.
func digestPrefix(image string) string {
	digest := image
	if i := strings.LastIndex(digest, "@sha256:"); i >= 0 {
		digest = digest[i+len("@sha256:"):]
	}
	if len(digest) > 8 {
		digest = digest[:8]
	}
	return digest
}

// deleteActorLater registers a best-effort actor deletion to run at cleanup,
// after the test's own assertions. Failures are ignored: the cluster is torn
// down wholesale by kind-down anyway.
func deleteActorLater(t *testing.T, adapter substrate.Client, actorName string) {
	t.Helper()
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		_ = adapter.DeleteActor(cleanupCtx, actorName)
	})
}

// runFixture bundles the wiring the HandleTask-driven tests share.
type runFixture struct {
	ctx           context.Context
	cfg           config.Config
	adapter       substrate.Client
	store         *journal.SQLiteStore
	multica       multicaclient.Client
	multicaServer *multicaFixture
	orch          *orchestrator.Orchestrator
	task          multicaclient.Task
	actorName     string
	// cluster and providerFor let a test build additional orchestrators (for
	// example a recovery pass) over the same collaborators.
	cluster     *cluster
	providerFor func(profile, actorName string) (provider.Provider, error)
}

// startRun wires the scaffolding the HandleTask-driven integration tests
// share: a cluster connection, config pointed at the multica fixture daemon
// (with a DNS name so ateapi accepts the derived egress rule), the
// digest-pinned actor template, a SQLite journal, and an orchestrator.
// ensureTemplate provisions the actor template and skips when its image is
// unknown. suffix names the run ("run-<suffix>"), task ("task-<suffix>"),
// issue ("issue-<suffix>"), and derived actor name.
func startRun(t *testing.T, ensureTemplate func(*cluster) string, profileName, model, modelProvider, suffix string) *runFixture {
	t.Helper()
	c := newCluster(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	cfg := c.config(t)
	multicaServer := newMulticaFixture(t)
	cfg.Multica.ServerURL = strings.Replace(multicaServer.server.URL, "127.0.0.1", "localhost", 1)
	cfg.Multica.Token = fixturePAT
	cfg.Multica.WorkspaceID = multicaServer.workspaceID

	// The atespace must exist before any template references it (FK-enforced),
	// so ensure it before ensureTemplate.
	adapter := c.adapter(t, cfg)
	if err := adapter.EnsureAtespace(ctx, cfg.Substrate.Atespace); err != nil {
		t.Fatalf("EnsureAtespace: %v", err)
	}

	template := ensureTemplate(c)

	cfg.Profiles = map[string]config.Profile{
		profileName: {
			ActorTemplate: template,
			Model:         model,
			ModelProvider: modelProvider,
			Agents:        []string{"build"},
		},
	}
	cfg.DefaultProfile = profileName

	store, err := journal.NewSQLite(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	providerFor := func(_ string, actorName string) (provider.Provider, error) {
		return opencode.NewOpenCode(c.routerClient(t, cfg, actorName)), nil
	}
	multica := multicaclient.New(cfg, nil)
	orch := orchestrator.New(orchestrator.Deps{
		Store:       store,
		Multica:     multica,
		Substrate:   adapter,
		Credentials: substrate.NewK8sCredentials(c.client),
		ProviderFor: providerFor,
		Cfg:         cfg,
	})

	task := multicaclient.Task{
		RunID:       "run-" + suffix,
		TaskID:      "task-" + suffix,
		RuntimeID:   multicaServer.runtimeID,
		WorkspaceID: multicaServer.workspaceID,
		AgentID:     "agent-it",
		Kind:        "issue",
		IssueID:     "issue-" + suffix,
		IssueStatus: "todo",
		AuthToken:   multicaServer.taskToken,
	}
	actorName := "multica-issue-issue-" + suffix
	deleteActorLater(t, adapter, actorName)

	return &runFixture{
		ctx:           ctx,
		cfg:           cfg,
		adapter:       adapter,
		store:         store,
		multica:       multica,
		multicaServer: multicaServer,
		orch:          orch,
		task:          task,
		actorName:     actorName,
		cluster:       c,
		providerFor:   providerFor,
	}
}

func TestSubstrateLifecycle(t *testing.T) {
	c := newCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	adapter := c.adapter(t, c.config(t))
	if err := adapter.EnsureAtespace(ctx, c.atespace); err != nil {
		t.Fatalf("EnsureAtespace: %v", err)
	}
	template := c.ensureFixtureTemplate(t)

	actor := "multica-it-lifecycle-" + randomSuffix(t)
	deleteActorLater(t, adapter, actor)

	if err := adapter.CreateActor(ctx, actor, template); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	if _, err := adapter.ResumeActor(ctx, actor); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	waitForState(t, ctx, adapter, actor, "RUNNING", 30*time.Second)

	if err := adapter.SuspendActor(ctx, actor, true); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	waitForState(t, ctx, adapter, actor, "SUSPENDED", 30*time.Second)

	if _, err := adapter.ResumeActor(ctx, actor); err != nil {
		t.Fatalf("ResumeActor after suspend: %v", err)
	}
	waitForState(t, ctx, adapter, actor, "RUNNING", 5*time.Second)

	if err := adapter.DeleteActor(ctx, actor); err != nil {
		t.Fatalf("DeleteActor: %v", err)
	}
	waitForState(t, ctx, adapter, actor, "NOTFOUND", 30*time.Second)
}

func TestEndToEndRun(t *testing.T) {
	rf := startRun(t, func(c *cluster) string { return c.ensureFixtureTemplate(t) },
		"fixture", "fixture/fixture-model", "anthropic", "it")

	ctx, adapter, actorName := rf.ctx, rf.adapter, rf.actorName
	multicaServer := rf.multicaServer

	// Mimic ClaimLoop's /start ack so HandleTask sees real-claim server state.
	if err := rf.multica.StartTask(ctx, rf.task); err != nil {
		t.Fatalf("StartTask: %v (multica calls: %s)", err, multicaServer.summary())
	}
	if err := rf.orch.HandleTask(ctx, rf.task); err != nil {
		t.Fatalf("HandleTask: %v (multica calls: %s)", err, multicaServer.summary())
	}

	run, err := rf.store.Run(ctx, rf.task.RunID)
	if err != nil {
		t.Fatalf("read run: %v", err)
	}
	if run.Status != "done" {
		t.Fatalf("run status = %q, want done (multica calls: %s)", run.Status, multicaServer.summary())
	}
	if !strings.Contains(multicaServer.completeOutput(), "fixture agent completed the task") {
		t.Fatalf("completion output = %q, want the fixture reply", multicaServer.completeOutput())
	}
	if !multicaServer.transcriptContains("fixture agent completed the task") {
		t.Fatalf("transcripts = %v, want the fixture reply", multicaServer.transcripts())
	}
	if got := multicaServer.callsFor("start"); got != 1 {
		t.Fatalf("/start calls = %d, want 1", got)
	}
	if got := multicaServer.callsFor("messages"); got < 1 {
		t.Fatalf("/messages calls = %d, want at least 1", got)
	}
	if got := multicaServer.statusSequence(); strings.Join(got, ",") != "in_progress,in_review" {
		t.Fatalf("issue status transitions = %v, want [in_progress in_review]", got)
	}

	// Pinned: the orchestrator never calls /session (the session is journaled).
	if got := multicaServer.callsFor("session"); got != 0 {
		t.Fatalf("/session calls = %d, want 0", got)
	}

	waitForState(t, ctx, adapter, actorName, "SUSPENDED", 60*time.Second)
}

func TestEgressInjection(t *testing.T) {
	c := newCluster(t)
	if c.fixtureImage == "" {
		t.Skip("fixture image digest unknown; run `mise run kind-up` or set INTEGRATION_FIXTURE_IMAGE")
	}
	if err := reachable(c.egressURL); err != nil {
		t.Skipf("egress upstream %s is unreachable from the test host: %v (the actor may still reach it; set INTEGRATION_EGRESS_URL)", c.egressURL, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cfg := c.config(t)
	adapter := c.adapter(t, cfg)
	if err := adapter.EnsureAtespace(ctx, cfg.Substrate.Atespace); err != nil {
		t.Fatalf("EnsureAtespace: %v", err)
	}
	template := c.ensureFixtureTemplate(t)

	secretValue := "it-egress-" + randomSuffix(t)
	secretName := "multica-it-egress-" + randomSuffix(t)
	creds := substrate.NewK8sCredentials(c.client)
	if err := creds.EnsureSecret(ctx, c.credentialNamespace, secretName, "token", secretValue); err != nil {
		t.Fatalf("create egress test Secret: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		_ = creds.DeleteSecret(cleanupCtx, c.credentialNamespace, secretName)
	})

	actor := "multica-it-egress-" + randomSuffix(t)
	deleteActorLater(t, adapter, actor)
	if err := adapter.CreateActor(ctx, actor, template); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}

	target, err := url.Parse(c.egressURL)
	if err != nil {
		t.Fatalf("parse INTEGRATION_EGRESS_URL: %v", err)
	}
	const header = "X-Egress-Test"
	if err := adapter.EnsureEgressPolicy(ctx, actor, []substrate.EgressRule{{
		Hostnames:     []string{target.Hostname()},
		Header:        header,
		Prefix:        "",
		CredentialURI: fmt.Sprintf("ate-secret://k8s.io/default/%s/%s/token", c.credentialNamespace, secretName),
	}}); err != nil {
		t.Fatalf("EnsureEgressPolicy: %v", err)
	}

	if _, err := adapter.ResumeActor(ctx, actor); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	waitForState(t, ctx, adapter, actor, "RUNNING", 30*time.Second)

	client := c.routerClient(t, cfg, actor)
	query := url.Values{}
	query.Set("url", c.egressURL)
	query.Set("header", header)
	query.Set("needle", secretValue)

	deadline := time.Now().Add(60 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/egress?"+query.Encode(), nil)
		if err != nil {
			t.Fatalf("build /egress request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			last = err.Error()
			time.Sleep(time.Second)
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		var result struct {
			Status int                 `json:"status"`
			Body   string              `json:"body"`
			Error  string              `json:"error"`
			Leaked bool                `json:"leaked"`
			Header map[string][]string `json:"headers"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			last = fmt.Sprintf("HTTP %d: invalid /egress response", resp.StatusCode)
			time.Sleep(time.Second)
			continue
		}
		if result.Error != "" {
			last = result.Error
			time.Sleep(time.Second)
			continue
		}
		if result.Status == http.StatusOK || result.Status == http.StatusNotFound {
			if !strings.Contains(result.Body, secretValue) && !headerContains(result.Header, header, secretValue) {
				t.Fatalf("egress response did not show the injected credential (status %d)", result.Status)
			}
			if result.Leaked {
				t.Fatalf("the real credential value was visible in the actor environment or workspace")
			}
			return
		}
		last = fmt.Sprintf("upstream status %d", result.Status)
		time.Sleep(time.Second)
	}
	t.Fatalf("egress injection did not succeed before the deadline: %s", last)
}

// TestActorServerRejectsWrongPassword exercises the actor server's Basic-auth
// contract through the router path. The fixture agent enforces Basic auth
// (user "opencode") on every route when a password is set — middleware that
// runs before any handler — so a wrong password must yield 401 with
// WWW-Authenticate on a representative route where the correct password
// reaches the handler (404 for an unknown session), and never 401.
func TestActorServerRejectsWrongPassword(t *testing.T) {
	c := newCluster(t)
	if c.fixtureImage == "" {
		t.Skip("fixture image digest unknown; run `mise run kind-up` or set INTEGRATION_FIXTURE_IMAGE")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	cfg := c.config(t)
	adapter := c.adapter(t, cfg)
	if err := adapter.EnsureAtespace(ctx, cfg.Substrate.Atespace); err != nil {
		t.Fatalf("EnsureAtespace: %v", err)
	}
	template := c.ensureFixtureTemplate(t)

	actor := "multica-it-auth-" + randomSuffix(t)
	deleteActorLater(t, adapter, actor)
	if err := adapter.CreateActor(ctx, actor, template); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	if _, err := adapter.ResumeActor(ctx, actor); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	waitForState(t, ctx, adapter, actor, "RUNNING", 30*time.Second)

	// Same wiring as routerClient (which builds the provider's client with the
	// correct password): the actor HTTP client dials through atenet-router and
	// carries Basic auth on every request.
	for _, attempt := range []struct {
		name       string
		password   string
		wantStatus int
	}{
		{"wrong password", fixturePassword + "-wrong", http.StatusUnauthorized},
		{"correct password", fixturePassword, http.StatusNotFound},
	} {
		t.Run(attempt.name, func(t *testing.T) {
			c.ensureRouterCertificate(t)
			client, err := substrate.NewActorHTTPClient(cfg, actor, "opencode", attempt.password)
			if err != nil {
				t.Fatalf("build actor HTTP client: %v", err)
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/session/does-not-exist", nil)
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
				if www := resp.Header.Get("WWW-Authenticate"); !strings.HasPrefix(www, `Basic realm="opencode"`) {
					t.Fatalf("WWW-Authenticate = %q, want the Basic opencode challenge", www)
				}
			}
		})
	}
}

// ensureFixtureTemplate ensures the digest-pinned fixture-agent template. The
// name includes the digest prefix because ateapi templates are immutable.
func (c *cluster) ensureFixtureTemplate(t *testing.T) string {
	t.Helper()
	if c.fixtureImage == "" {
		t.Skip("fixture image digest unknown; run `mise run kind-up` or set INTEGRATION_FIXTURE_IMAGE")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	adapter := c.adapter(t, c.config(t))
	digest := digestPrefix(c.fixtureImage)
	name := "multica-it-fixture-" + digest + "-auth"
	spec := substrate.TemplateSpec{
		Name:             name,
		Image:            c.fixtureImage,
		MemoryMB:         512,
		CPUMillis:        500,
		SnapshotFidelity: "MEMORY",
		MountTrustBundle: true,
		Env:              map[string]string{"OPENCODE_SERVER_PASSWORD": fixturePassword},
	}
	if err := adapter.EnsureTemplate(ctx, spec); err != nil {
		t.Fatalf("EnsureTemplate: %v", err)
	}
	return name
}

func waitForState(t *testing.T, ctx context.Context, adapter substrate.Client, actor, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for time.Now().Before(deadline) {
		state, err := adapter.ActorState(ctx, actor)
		if err != nil {
			t.Fatalf("ActorState(%s): %v", actor, err)
		}
		last = state.State
		if state.State == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("actor %s state = %q after %s, want %q", actor, last, timeout, want)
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
		if !strings.EqualFold(key, name) {
			continue
		}
		for _, candidate := range values {
			if strings.Contains(candidate, value) {
				return true
			}
		}
	}
	return false
}

// multicaFixture implements the daemon-protocol routes one issue run touches.
type multicaFixture struct {
	server      *httptest.Server
	runtimeID   string
	workspaceID string
	issueID     string
	taskToken   string
	pat         string

	mu           sync.Mutex
	claimed      bool
	calls        map[string]int
	statuses     []string
	output       string
	transcripts_ []multicaclient.TranscriptMessage
	issueStatus  string
	revision     int64
	taskStatus   string
}

func newMulticaFixture(t *testing.T) *multicaFixture {
	t.Helper()
	m := &multicaFixture{
		runtimeID:   "runtime-it",
		workspaceID: "workspace-it",
		issueID:     "issue-it",
		taskToken:   "mat-integration-task-token",
		pat:         fixturePAT,
		calls:       map[string]int{},
		issueStatus: "todo",
		revision:    1,
		taskStatus:  "running",
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/daemon/register", func(w http.ResponseWriter, r *http.Request) {
		writeFixtureJSON(w, map[string]any{
			"runtimes": []map[string]string{{
				"id":       m.runtimeID,
				"provider": multicaclient.Provider,
			}},
		})
	})
	mux.HandleFunc("POST /api/daemon/runtimes/{id}/tasks/claim", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.claimed {
			writeFixtureJSON(w, map[string]any{"task": nil})
			return
		}
		m.claimed = true
		writeFixtureJSON(w, map[string]any{"task": map[string]any{
			"id":               "task-it",
			"agent_id":         "agent-it",
			"runtime_id":       m.runtimeID,
			"workspace_id":     m.workspaceID,
			"issue_id":         m.issueID,
			"issue_identifier": "IT-1",
			"issue_title":      "Integration fixture issue",
			"issue_status":     "todo",
			"auth_token":       m.taskToken,
			"agent": map[string]string{
				"id":           "agent-it",
				"instructions": "Integration fixture agent",
			},
		}})
	})
	mux.HandleFunc("GET /api/daemon/tasks/{id}/status", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		status := m.taskStatus
		m.mu.Unlock()
		writeFixtureJSON(w, map[string]any{"status": status})
	})
	mux.HandleFunc("POST /api/daemon/tasks/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		action := r.PathValue("action")
		m.mu.Lock()
		m.calls[action]++
		m.mu.Unlock()

		switch action {
		case "messages":
			var body struct {
				Messages []multicaclient.TranscriptMessage `json:"messages"`
			}
			_ = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body)
			m.mu.Lock()
			m.transcripts_ = append(m.transcripts_, body.Messages...)
			m.mu.Unlock()
		case "complete":
			var body struct {
				Output string `json:"output"`
			}
			_ = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body)
			m.mu.Lock()
			m.output = body.Output
			m.mu.Unlock()
		}
		writeFixtureJSON(w, map[string]any{})
	})
	mux.HandleFunc("POST /api/daemon/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		writeFixtureJSON(w, map[string]any{})
	})
	mux.HandleFunc("GET /api/working-agents", func(w http.ResponseWriter, r *http.Request) {
		writeFixtureJSON(w, []any{})
	})
	mux.HandleFunc("GET /api/issues/{id}", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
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
		// Model the real server's status guard: a status change bumps the
		// revision. The bridge's onStart re-hydrates after its in_progress
		// transition, so the finalize transition carries the new marker.
		if body.Status != m.issueStatus {
			m.revision++
		}
		m.issueStatus = body.Status
		m.statuses = append(m.statuses, body.Status)
		writeFixtureJSON(w, map[string]any{
			"id":       m.issueID,
			"status":   m.issueStatus,
			"revision": m.revision,
		})
	})

	handler := m.requireAuth(mux)
	m.server = httptest.NewServer(handler)
	t.Cleanup(m.server.Close)
	return m
}

// requireAuth centralizes bearer-token enforcement on the fixture, matching
// the real daemon's split as internal/multicaclient sends it: the workspace
// PAT guards the daemon-control surface (/api/daemon/*, /api/working-agents —
// `Bearer <cfg.Multica.Token>` via client.do), while the task-scoped token
// guards the task surfaces — /api/issues (issueDo refuses to fall back to the
// PAT), /api/attachments (GetAttachment/FetchAttachment) and /api/upload-file
// (UploadAttachment). Every route demands one of the two; there is no
// unauthenticated surface.
func (m *multicaFixture) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expected := m.pat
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
	return append([]string(nil), m.statuses...)
}

func (m *multicaFixture) completeOutput() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.output
}

func (m *multicaFixture) transcripts() []multicaclient.TranscriptMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]multicaclient.TranscriptMessage(nil), m.transcripts_...)
}

func (m *multicaFixture) transcriptContains(text string) bool {
	for _, message := range m.transcripts() {
		if strings.Contains(message.Content, text) {
			return true
		}
	}
	return false
}

// transcriptCount counts the transcript messages whose content contains text,
// so tests can assert a report was delivered exactly once.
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
	for _, message := range m.transcripts() {
		if message.Type == msgType {
			return true
		}
	}
	return false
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
