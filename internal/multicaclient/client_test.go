package multicaclient

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

func testConfig(serverURL string) config.Config {
	cfg := config.Config{}
	cfg.Multica.ServerURL = serverURL
	cfg.Multica.Token = "pat-token"
	cfg.Multica.WorkspaceID = "ws-1"
	cfg.Multica.BridgeName = "Multica Substrate"
	cfg.Multica.Provider = config.DefaultMulticaProvider
	return cfg
}

// The process context has no deadline, so dial/TLS/header time must be bounded — but no blanket Client.Timeout (kills the long-poll claim).
func TestNewDefaultHTTPClientHasTransportTimeouts(t *testing.T) {
	c := New(testConfig("https://m.example"), nil)
	cli := c.(*client)
	if cli.hc == http.DefaultClient {
		t.Fatal("a nil client must not fall back to http.DefaultClient (no timeouts)")
	}
	if cli.hc.Timeout != 0 {
		t.Fatalf("Client.Timeout = %v, want 0 (a blanket timeout kills the long-poll claim)", cli.hc.Timeout)
	}
	tr, ok := cli.hc.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport type %T, want *http.Transport", cli.hc.Transport)
	}
	if tr.TLSHandshakeTimeout == 0 {
		t.Fatal("TLSHandshakeTimeout must be set")
	}
	if tr.ResponseHeaderTimeout == 0 {
		t.Fatal("ResponseHeaderTimeout must be set")
	}
	if tr.IdleConnTimeout == 0 {
		t.Fatal("IdleConnTimeout must be set")
	}
	if tr.DialContext == nil {
		t.Fatal("DialContext with a dial timeout must be set")
	}
}

func taskClaim(id string) map[string]any {
	return map[string]any{
		"id":               id,
		"task_id":          id,
		"agent_id":         "agent-1",
		"runtime_id":       "rt-123",
		"workspace_id":     "ws-1",
		"issue_id":         "issue-1",
		"issue_title":      "Fix the thing",
		"issue_status":     "todo",
		"auth_token":       "mat_task_token",
		"agent":            map[string]any{"id": "agent-1", "instructions": "be nice"},
		"issue_identifier": "MUL-1",
	}
}

func TestRegisterAndClaim(t *testing.T) {
	fx := newFixture(t)
	fx.claimQueue = []map[string]any{taskClaim("task-1")}

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runtimeID, err := c.Register(ctx, RegisterRequest{
		WorkspaceID: "ws-1",
		DaemonID:    "daemon-1",
		DeviceName:  "test device",
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if runtimeID != "rt-123" {
		t.Fatalf("runtimeID = %q, want rt-123", runtimeID)
	}
	rt, _ := fx.registerBody["runtimes"].([]any)
	first := rt[0].(map[string]any)
	if first["runtime_mode"] != "cloud" {
		t.Fatalf("register runtime_mode = %v, want cloud", first["runtime_mode"])
	}
	if first["type"] != Provider {
		t.Fatalf("register type = %v, want %v", first["type"], Provider)
	}

	handled := make(chan string, 1)
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			handled <- task.TaskID
			return nil
		})
	}()

	select {
	case id := <-handled:
		if id != "task-1" {
			t.Fatalf("handled task %q, want task-1", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not deliver a task")
	}
	// ClaimLoop must ack via /start automatically.
	time.Sleep(50 * time.Millisecond)
	fx.mu.Lock()
	started := append([]string(nil), fx.started...)
	fx.mu.Unlock()
	if len(started) == 0 || started[0] != "task-1" {
		t.Fatalf("StartTask ack not observed; started=%v", started)
	}

	cancel()
	// Join the loop goroutine: it reads the claimBackoff/pollInterval package
	// vars, so it must be gone before later tests reassign them.
	<-loopDone
}

// The configured provider identity is sent verbatim and validated against
// the response: setting MULTICA_PROVIDER to a previously registered
// identity re-registers onto that identity's runtime row, so agents bound
// to it stay bound.
func TestRegisterUsesConfiguredProvider(t *testing.T) {
	fx := newFixture(t)
	cfg := testConfig(fx.url())
	cfg.Multica.Provider = "Qoder_Cloud" // the server normalizes providers to lowercase
	c := New(cfg, http.DefaultClient)

	_, err := c.Register(context.Background(), RegisterRequest{WorkspaceID: "ws-1"})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	rt, _ := fx.registerBody["runtimes"].([]any)
	first := rt[0].(map[string]any)
	if first["type"] != "Qoder_Cloud" {
		t.Fatalf("register type = %v, want the configured provider verbatim", first["type"])
	}
}

// TestClaimTaskIDComesFromTaskIDField pins the claim wire format: the payload's
// `id` is the run ID and the distinct `task_id` keys the task lifecycle routes
// (/api/daemon/tasks/{task_id}/start|complete|fail|status). When the daemon's
// `id` is a run ID, routing by `id` would make every task fail silently.
func TestClaimTaskIDComesFromTaskIDField(t *testing.T) {
	fx := newFixture(t)
	payload := taskClaim("run-1")
	payload["task_id"] = "task-9"
	fx.claimQueue = []map[string]any{payload}

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan Task, 1)
	loopDone := make(chan struct{})
	defer func() {
		cancel()
		<-loopDone
	}()
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			got <- task
			return nil
		})
	}()

	var task Task
	select {
	case task = <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not deliver a task")
	}
	if task.RunID != "run-1" {
		t.Fatalf("RunID = %q, want run-1 (claim payload `id` is the run ID)", task.RunID)
	}
	if task.TaskID != "task-9" {
		t.Fatalf("TaskID = %q, want task-9 (claim payload `task_id` routes /api/daemon/tasks)", task.TaskID)
	}
	// The /start ack must be keyed by task_id, not id.
	time.Sleep(50 * time.Millisecond)
	fx.mu.Lock()
	started := append([]string(nil), fx.started...)
	fx.mu.Unlock()
	if len(started) == 0 || started[0] != "task-9" {
		t.Fatalf("StartTask ack keyed by %v, want task-9", started)
	}
}

func TestPostTranscriptCarriesIdempotencyKey(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}

	msg := TranscriptMessage{
		Type:           "text",
		Content:        "hello",
		Seq:            7,
		IdempotencyKey: "qoder:evt-1",
		CreatedAt:      time.Now().UTC(),
	}
	if err := c.PostTranscript(context.Background(), task, msg); err != nil {
		t.Fatalf("PostTranscript: %v", err)
	}
	fx.mu.Lock()
	msgs := fx.transcripts["task-1"]
	fx.mu.Unlock()
	if len(msgs) != 1 {
		t.Fatalf("transcripts = %d, want 1", len(msgs))
	}
	if msgs[0]["idempotency_key"] != "qoder:evt-1" {
		t.Fatalf("idempotency_key = %v", msgs[0]["idempotency_key"])
	}
	if int(msgs[0]["seq"].(float64)) != 7 {
		t.Fatalf("seq = %v, want 7", msgs[0]["seq"])
	}
}

func TestPostTranscriptDedupe(t *testing.T) {
	fx := newFixture(t)
	fx.dedupeOn = true
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}

	msg := TranscriptMessage{Type: "text", Content: "x", IdempotencyKey: "k", Seq: 1, CreatedAt: time.Now().UTC()}
	if err := c.PostTranscript(context.Background(), task, msg); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := c.PostTranscript(context.Background(), task, msg); err != nil {
		t.Fatalf("second: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if got := fx.transcripts["task-1"][1]["_duplicate"]; got != true {
		t.Fatalf("second transcript not flagged duplicate: %v", got)
	}
}

// Retry with the same key records once.
func TestTranscriptRetrySameIdempotencyKey(t *testing.T) {
	fx := newFixture(t)
	fx.failNextTranscript = true
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}

	msg := TranscriptMessage{Type: "text", Content: "x", IdempotencyKey: "k", Seq: 1, CreatedAt: time.Now().UTC()}
	if err := c.PostTranscript(context.Background(), task, msg); err == nil {
		t.Fatalf("expected first transcript to fail")
	}
	if err := c.PostTranscript(context.Background(), task, msg); err != nil {
		t.Fatalf("retry with same key: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.transcripts["task-1"]) != 1 {
		t.Fatalf("transcripts = %d, want 1 (retry recorded once)", len(fx.transcripts["task-1"]))
	}
	if fx.transcripts["task-1"][0]["idempotency_key"] != "k" {
		t.Fatalf("retry idempotency_key = %v", fx.transcripts["task-1"][0]["idempotency_key"])
	}
}

func TestSetIssueStatusSendsRevisionMarker(t *testing.T) {
	fx := newFixture(t)
	fx.issues["issue-1"] = map[string]any{
		"id": "issue-1", "title": "T", "description": "D", "status": "todo", "revision": int64(7),
	}
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token"}

	if err := c.SetIssueStatus(context.Background(), task, "in_review", "7"); err != nil {
		t.Fatalf("SetIssueStatus: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.issueStatusSet) != 1 {
		t.Fatalf("issue status sets = %d, want 1", len(fx.issueStatusSet))
	}
	body := fx.issueStatusSet[0]
	if body["status"] != "in_review" {
		t.Fatalf("status = %v", body["status"])
	}
	if body["expected_revision"] != float64(7) {
		t.Fatalf("expected_revision = %v, want 7", body["expected_revision"])
	}
}

func TestSetIssueStatusRequiresRevisionMarker(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	err := c.SetIssueStatus(context.Background(), Task{IssueID: "issue-1"}, "in_review", "")
	if !errors.Is(err, ErrRevisionMarkerRequired) {
		t.Fatalf("err = %v, want ErrRevisionMarkerRequired", err)
	}
}

func TestPostCommentReturnsTriggerOutcomes(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token"}

	outcomes, err := c.PostComment(context.Background(), task, "@agent hello")
	if err != nil {
		t.Fatalf("PostComment: %v", err)
	}
	if len(outcomes) != 1 || outcomes[0].TargetID != "a1" {
		t.Fatalf("outcomes = %v", outcomes)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.comments) != 1 || fx.comments[0].body["content"] != "@agent hello" {
		t.Fatalf("comments = %v", fx.comments)
	}
}

func TestPostCommentSetsParentID(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token", TriggerCommentID: "parent-1"}

	if _, err := c.PostComment(context.Background(), task, "reply"); err != nil {
		t.Fatalf("PostComment: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.comments) != 1 {
		t.Fatalf("comments = %d, want 1", len(fx.comments))
	}
	if fx.comments[0].body["parent_id"] != "parent-1" {
		t.Fatalf("parent_id = %v, want parent-1", fx.comments[0].body["parent_id"])
	}
}

func TestFetchAttachmentUsesTaskToken(t *testing.T) {
	fx := newFixture(t)
	fx.attachmentMeta["att-1"] = map[string]any{
		"id": "att-1", "filename": "spec.pdf", "content_type": "application/pdf",
		"size_bytes": int64(11), "download_url": "/api/attachments/att-1/download",
	}
	fx.attachmentData["att-1"] = []byte("hello world")
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_task_token", IssueID: "issue-1"}

	data, err := c.FetchAttachment(context.Background(), task, AttachmentRef{
		ID:          "att-1",
		DownloadURL: "/api/attachments/att-1/download",
		SizeBytes:   11,
	})
	if err != nil {
		t.Fatalf("FetchAttachment: %v", err)
	}
	if string(data) != "hello world" {
		t.Fatalf("data = %q", data)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.downloadAuth) != 1 {
		t.Fatalf("download auths = %d, want 1", len(fx.downloadAuth))
	}
	if fx.downloadAuth[0] != "Bearer mat_task_token" {
		t.Fatalf("download auth = %q, want task token", fx.downloadAuth[0])
	}
}

func TestFetchAttachmentResolvesMetadataWhenURLMissing(t *testing.T) {
	fx := newFixture(t)
	fx.attachmentMeta["att-1"] = map[string]any{
		"id": "att-1", "filename": "spec.pdf", "content_type": "application/pdf",
		"size_bytes": int64(11), "download_url": "/api/attachments/att-1/download",
	}
	fx.attachmentData["att-1"] = []byte("hello world")
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_task_token"}

	data, err := c.FetchAttachment(context.Background(), task, AttachmentRef{ID: "att-1", NeedsMetadata: true})
	if err != nil {
		t.Fatalf("FetchAttachment: %v", err)
	}
	if string(data) != "hello world" {
		t.Fatalf("data = %q", data)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.attachmentAuth) == 0 || fx.attachmentAuth[0] != "Bearer mat_task_token" {
		t.Fatalf("metadata auth = %v, want task token", fx.attachmentAuth)
	}
}

func TestGetAttachmentReturnsMetadata(t *testing.T) {
	fx := newFixture(t)
	fx.attachmentMeta["att-1"] = map[string]any{
		"id": "att-1", "filename": "spec.pdf", "content_type": "application/pdf",
		"size_bytes": int64(99), "download_url": "/api/attachments/att-1/download",
	}
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}

	ref, err := c.GetAttachment(context.Background(), task, "att-1")
	if err != nil {
		t.Fatalf("GetAttachment: %v", err)
	}
	if ref.DownloadURL != "/api/attachments/att-1/download" || ref.SizeBytes != 99 {
		t.Fatalf("ref = %+v", ref)
	}
}

func TestGetAttachmentNotFound(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}
	_, err := c.GetAttachment(context.Background(), task, "missing")
	if err == nil {
		t.Fatal("expected error")
	}
	var ae *APIError
	if !errors.As(err, &ae) {
		t.Fatalf("err = %v (%T), want *APIError", err, err)
	}
	if ae.Status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", ae.Status)
	}
}

func TestFetchAttachmentOversizeDeclared(t *testing.T) {
	fx := newFixture(t)
	fx.attachmentData["att-1"] = []byte("small")
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}

	// Above the hard cap: rejected before download.
	_, err := c.FetchAttachment(context.Background(), task, AttachmentRef{
		ID: "att-1", DownloadURL: "/api/attachments/att-1/download", SizeBytes: 10 << 20,
	})
	if !errors.Is(err, ErrAttachmentOversize) {
		t.Fatalf("err = %v, want ErrAttachmentOversize", err)
	}
	fx.mu.Lock()
	auths := len(fx.downloadAuth)
	fx.mu.Unlock()
	if auths != 0 {
		t.Fatalf("download auths = %d, want 0 (rejected before download)", auths)
	}
}

func TestFetchAttachmentOversizeDeclaredZero(t *testing.T) {
	fx := newFixture(t)
	// Declared size 0 (unknown) exercises the post-resolve hard limit.
	big := make([]byte, maxAttachmentBytes+1)
	for i := range big {
		big[i] = 'x'
	}
	fx.attachmentData["att-1"] = big
	fx.attachmentMeta["att-1"] = map[string]any{
		"id": "att-1", "filename": "big.bin", "content_type": "application/octet-stream",
		"size_bytes": int64(0), "download_url": "/api/attachments/att-1/download",
	}
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}

	_, err := c.FetchAttachment(context.Background(), task, AttachmentRef{
		ID: "att-1", DownloadURL: "/api/attachments/att-1/download", SizeBytes: 0,
	})
	if !errors.Is(err, ErrAttachmentOversize) {
		t.Fatalf("err = %v, want ErrAttachmentOversize", err)
	}
}

func TestFetchAttachmentNotFound(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_token"}
	_, err := c.FetchAttachment(context.Background(), task, AttachmentRef{
		ID: "missing", DownloadURL: "/api/attachments/missing/download", SizeBytes: 10,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !IsNotFound(err) {
		t.Fatalf("err = %v, want IsNotFound", err)
	}
}

func TestUploadAttachment(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_task_token"}

	id, err := c.UploadAttachment(context.Background(), task, "report.csv", []byte("a,b\n1,2\n"))
	if err != nil {
		t.Fatalf("UploadAttachment: %v", err)
	}
	if id != "att-new" {
		t.Fatalf("attachment id = %q, want att-new", id)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.uploads) != 1 {
		t.Fatalf("uploads = %d, want 1", len(fx.uploads))
	}
	got := fx.uploads[0]
	if got.filename != "report.csv" || got.name != "report.csv" {
		t.Fatalf("filename/name = %q/%q", got.filename, got.name)
	}
	if got.taskID != "task-1" {
		t.Fatalf("task_id = %q, want task-1", got.taskID)
	}
	if got.auth != "Bearer mat_task_token" {
		t.Fatalf("auth = %q, want the task token", got.auth)
	}
	if got.workspaceID != "ws-1" {
		t.Fatalf("workspace header = %q, want ws-1", got.workspaceID)
	}
	if string(got.data) != "a,b\n1,2\n" {
		t.Fatalf("uploaded data = %q", got.data)
	}
}

func TestUploadAttachmentSanitizesFilename(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{TaskID: "task-1", AuthToken: "mat_task_token"}

	_, err := c.UploadAttachment(context.Background(), task, "evil\r\nname\x00.txt", []byte("a"))
	if err != nil {
		t.Fatalf("UploadAttachment: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.uploads) != 1 {
		t.Fatalf("uploads = %d, want 1", len(fx.uploads))
	}
	got := fx.uploads[0]
	if got.filename != "evilname.txt" || got.name != "evilname.txt" {
		t.Fatalf("filename/name = %q/%q, want control characters removed", got.filename, got.name)
	}
}

func TestUploadAttachmentRequiresTaskToken(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	_, err := c.UploadAttachment(context.Background(), Task{TaskID: "task-1"}, "a.txt", []byte("a"))
	if !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("err = %v, want ErrTaskCredentialRequired", err)
	}
}

func TestUploadAttachmentEmptyIDIsError(t *testing.T) {
	fx := newFixture(t)
	fx.uploadEmptyID = true
	c := New(testConfig(fx.url()), http.DefaultClient)
	_, err := c.UploadAttachment(context.Background(), Task{TaskID: "task-1", AuthToken: "mat_token"}, "a.txt", []byte("a"))
	if err == nil {
		t.Fatal("expected an error for an empty attachment id")
	}
}

func TestUploadAttachmentRefusedOmitsBody(t *testing.T) {
	fx := newFixture(t)
	fx.uploadStatus = http.StatusForbidden
	c := New(testConfig(fx.url()), http.DefaultClient)
	_, err := c.UploadAttachment(context.Background(), Task{TaskID: "task-1", AuthToken: "mat_token"}, "a.txt", []byte("a"))
	if err == nil {
		t.Fatal("expected an error")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusForbidden {
		t.Fatalf("err = %v, want a 403 APIError", err)
	}
	if strings.Contains(err.Error(), "boom") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error text leaks the response body: %v", err)
	}
}

func TestRegisterRejectsUnexpectedRuntimeCount(t *testing.T) {
	fx := newFixture(t)
	fx.registerExtraRuntime = true
	c := New(testConfig(fx.url()), http.DefaultClient)
	_, err := c.Register(context.Background(), RegisterRequest{
		WorkspaceID: "ws-1", DaemonID: "d", DeviceName: "x",
	})
	if err == nil {
		t.Fatal("expected error from unexpected runtime count")
	}
}

func TestRegisterDerivesStableDaemonID(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	if _, err := c.Register(context.Background(), RegisterRequest{
		WorkspaceID: "ws-1", DaemonID: "", DeviceName: "x",
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	fx.mu.Lock()
	daemonID, _ := fx.registerBody["daemon_id"].(string)
	fx.mu.Unlock()
	if daemonID == "" {
		t.Fatal("derived daemon_id is empty")
	}
	want := deriveDaemonID("ws-1", "Multica Substrate")
	if daemonID != want {
		t.Fatalf("daemon_id = %q, want %q", daemonID, want)
	}
	if deriveDaemonID("ws-1", "Multica Substrate") != daemonID {
		t.Fatal("deriveDaemonID not deterministic")
	}
}

// Lookup follows Unwrap() []error trees, not single-unwrap chains.
func TestAPIErrorFoundThroughJoinedErrors(t *testing.T) {
	ae := &APIError{Status: http.StatusNotFound, Method: http.MethodGet, Path: "/api/daemon/tasks/t/status"}
	joined := errors.Join(errors.New("multica: transport failed"), ae)
	if !IsNotFound(joined) {
		t.Fatalf("IsNotFound(%v) = false, want true for a joined *APIError", joined)
	}
	if !IsAccessLost(joined) {
		t.Fatalf("IsAccessLost(%v) = false, want true for a joined *APIError", joined)
	}
	if !errStatus(joined, http.StatusNotFound) {
		t.Fatalf("errStatus = false, want true for a joined *APIError")
	}
	// A tree without an *APIError still classifies false.
	if IsNotFound(errors.Join(errors.New("multica: transport failed"))) {
		t.Fatal("IsNotFound = true, want false without an *APIError in the tree")
	}
}

// TestClaimLoopEmptyPollResetsErrorBackoff pins the contract that only claim
// errors escalate the backoff: an empty poll is itself a successful claim
// round-trip and must reset the escalation. Two 500s separated by empty polls
// must therefore be spaced by the base backoff, not the doubled delay.
func TestClaimLoopEmptyPollResetsErrorBackoff(t *testing.T) {
	fx := newFixture(t)
	// Script: claim #1 -> 500, #2 -> empty, #3 -> 500, #4 -> empty.
	fx.failClaimAt = map[int]bool{1: true, 3: true}

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	old := claimBackoff
	claimBackoff = 100 * time.Millisecond
	oldPoll := pollInterval
	pollInterval = 5 * time.Millisecond
	done := make(chan struct{})
	// Restore the package vars only after the loop goroutine has exited:
	// ClaimLoop reads them on every poll, so restoring earlier would race.
	defer func() {
		cancel()
		<-done
		claimBackoff = old
		pollInterval = oldPoll
	}()
	go func() {
		defer close(done)
		_ = c.ClaimLoop(ctx, func(_ context.Context, _ Task) error { return nil })
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		fx.mu.Lock()
		n := len(fx.claimTimes)
		fx.mu.Unlock()
		if n >= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d claim requests observed in 5s", n)
		}
		time.Sleep(2 * time.Millisecond)
	}
	fx.mu.Lock()
	gap := fx.claimTimes[3].Sub(fx.claimTimes[2])
	fx.mu.Unlock()
	// Gap between the second 500 and next poll = backoff; the empty poll must have reset it (base, not doubled).
	if gap >= 3*claimBackoff/2 {
		t.Fatalf("gap after second 500 = %v, want < %v (an empty poll must reset the error backoff)", gap, 3*claimBackoff/2)
	}
}

// TestClaimLoopRejectedClaimResetsErrorBackoff pins that a deterministic claim
// rejection is a successful round-trip for backoff purposes: like the
// empty-poll path it must reset the escalation, so a 500 following a rejected
// claim sleeps the base delay, not the doubled one.
func TestClaimLoopRejectedClaimResetsErrorBackoff(t *testing.T) {
	fx := newFixture(t)
	misrouted := taskClaim("task-misrouted")
	misrouted["runtime_id"] = "rt-other"
	// Script: claim #1 -> 500, #2 -> rejected claim, #3 -> 500, #4 -> next poll.
	fx.failClaimAt = map[int]bool{1: true, 3: true}
	fx.claimQueue = []map[string]any{misrouted}

	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-123"
	ctx, cancel := context.WithCancel(context.Background())
	old := claimBackoff
	claimBackoff = 100 * time.Millisecond
	oldPoll := pollInterval
	pollInterval = 5 * time.Millisecond
	done := make(chan struct{})
	// Restore the package vars only after the loop goroutine has exited:
	// ClaimLoop reads them on every poll, so restoring earlier would race.
	defer func() {
		cancel()
		<-done
		claimBackoff = old
		pollInterval = oldPoll
	}()
	go func() {
		defer close(done)
		_ = c.ClaimLoop(ctx, func(_ context.Context, _ Task) error { return nil })
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		fx.mu.Lock()
		n := len(fx.claimTimes)
		fx.mu.Unlock()
		if n >= 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d claim requests observed in 5s", n)
		}
		time.Sleep(2 * time.Millisecond)
	}
	fx.mu.Lock()
	gap := fx.claimTimes[3].Sub(fx.claimTimes[2])
	fx.mu.Unlock()
	// The rejected claim reset the escalation, so the sleep after the second
	// 500 is the base backoff, not the doubled one.
	if gap >= 3*claimBackoff/2 {
		t.Fatalf("gap after second 500 = %v, want < %v (a rejected claim must reset the error backoff)", gap, 3*claimBackoff/2)
	}
}

func TestClaimLoopBacksOffOnError(t *testing.T) {
	fx := newFixture(t)
	fx.failNextClaim = true
	fx.claimQueue = []map[string]any{taskClaim("task-1")}
	// shrink backoff so the test is fast and bounded.
	old := claimBackoff
	claimBackoff = time.Millisecond
	defer func() { claimBackoff = old }()

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan string, 1)
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			got <- task.TaskID
			return nil
		})
	}()
	select {
	case id := <-got:
		if id != "task-1" {
			t.Fatalf("handled %q", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop never recovered from injected 500")
	}
	cancel()
	<-loopDone
}

func TestClaimLoopFailsTaskOnHandlerError(t *testing.T) {
	fx := newFixture(t)
	fx.claimQueue = []map[string]any{taskClaim("task-1")}

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	boom := errors.New("handler explode")
	got := make(chan struct{}, 1)
	loopDone := make(chan struct{})
	// Join the loop goroutine before returning: it reads the claimBackoff/
	// pollInterval package vars, so it must be gone before later tests
	// reassign them.
	defer func() {
		cancel()
		<-loopDone
	}()
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, _ Task) error {
			got <- struct{}{}
			return boom
		})
	}()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never invoked")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		fx.mu.Lock()
		fail := fx.failed["task-1"]
		fx.mu.Unlock()
		if fail != nil {
			if fail["error"] != boom.Error() {
				t.Fatalf("fail error = %v, want %v", fail["error"], boom.Error())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("FailTask not observed after handler error")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestClaimLoopAccessLostTerminates(t *testing.T) {
	fx := newFixture(t)
	fx.accessLost = true
	fx.claimQueue = []map[string]any{taskClaim("task-1")}

	old := claimBackoff
	claimBackoff = time.Millisecond
	defer func() { claimBackoff = old }()

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, func(_ context.Context, _ Task) error { return nil })
	}()
	select {
	case err := <-done:
		if !IsAccessLost(err) {
			t.Fatalf("err = %v, want access-loss error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not terminate on access loss")
	}
}

func TestClaimLoopReturnsCtxErrOnCancel(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, func(_ context.Context, _ Task) error { return nil })
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ctx.Err()) {
			t.Fatalf("err = %v, want %v", err, ctx.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not return on cancel")
	}
}

func TestEmptyPollsUseFixedInterval(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)

	old := pollInterval
	pollInterval = 10 * time.Millisecond
	defer func() { pollInterval = old }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		_ = c.ClaimLoop(ctx, func(_ context.Context, _ Task) error { return nil })
		close(done)
	}()
	// 45ms ≈ several fixed-interval polls.
	time.Sleep(45 * time.Millisecond)
	cancel()
	<-done

	fx.mu.Lock()
	n := fx.claimRequests
	fx.mu.Unlock()
	// Fixed 10ms interval: ~4 polls in 45ms; exponential growth would yield ~2.
	if n < 3 {
		t.Fatalf("claim polls = %d, want >= 3 (empty polls must use fixed 10ms cadence)", n)
	}
}

func TestNoPATFallbackForTaskOps(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{IssueID: "issue-1"} // no AuthToken

	_, err := c.Issue(context.Background(), task)
	if !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("Issue err = %v, want ErrTaskCredentialRequired", err)
	}
	if _, err := c.PostComment(context.Background(), task, "x"); !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("PostComment err = %v, want ErrTaskCredentialRequired", err)
	}
	if err := c.SetIssueStatus(context.Background(), task, "done", "1"); !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("SetIssueStatus err = %v, want ErrTaskCredentialRequired", err)
	}
	if err := c.RecordSquadEvaluation(context.Background(), task, Evaluation{}); !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("RecordSquadEvaluation err = %v, want ErrTaskCredentialRequired", err)
	}
	if _, err := c.GetAttachment(context.Background(), task, "att-1"); !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("GetAttachment err = %v, want ErrTaskCredentialRequired", err)
	}
}

func TestAPIErrorTyped(t *testing.T) {
	fx := newFixture(t)
	fx.failNextClaim = true
	fx.failNextClaimStatus = 401
	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-123"

	_, err := cli.claim(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	var ae *APIError
	if !errors.As(err, &ae) {
		t.Fatalf("err = %v (%T), want *APIError", err, err)
	}
	if ae.Status != 401 {
		t.Fatalf("status = %d, want 401", ae.Status)
	}
	if !strings.Contains(ae.Error(), "multica: ") || !strings.Contains(ae.Error(), "401") {
		t.Fatalf("error text = %q", ae.Error())
	}
	if !IsAccessLost(err) {
		t.Fatalf("IsAccessLost(err) = false, want true for 401")
	}
	if IsNotFound(err) {
		t.Fatalf("IsNotFound(err) = true, want false for 401")
	}
}

func TestTaskStatus404Sentinel(t *testing.T) {
	fx := newFixture(t)
	fx.failNextStatus = true
	c := New(testConfig(fx.url()), http.DefaultClient)
	_, err := c.TaskStatus(context.Background(), "task-1")
	if err == nil {
		t.Fatal("expected error")
	}
	if !IsNotFound(err) {
		t.Fatalf("err = %v, want IsNotFound (404 = task deleted)", err)
	}
}

// A '%' must be escaped exactly once; a double escape decodes to a different ID.
func TestTaskStatusEscapesSpecialCharacterIDs(t *testing.T) {
	fx := newFixture(t)
	const id = "task%id"
	fx.statusByTask[id] = "running"
	c := New(testConfig(fx.url()), http.DefaultClient)

	status, err := c.TaskStatus(context.Background(), id)
	if err != nil {
		t.Fatalf("TaskStatus: %v", err)
	}
	if status != "running" {
		t.Fatalf("status = %q, want running (server must decode the path back to %q)", status, id)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.statusRequests) != 1 || fx.statusRequests[0] != "/api/daemon/tasks/task%25id/status" {
		t.Fatalf("wire paths = %v, want exactly one single-escaped request for %q", fx.statusRequests, id)
	}
}

func TestHeartbeatSendsRuntimeID(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-123"
	if _, err := c.Heartbeat(context.Background()); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if len(fx.heartbeats) != 1 || fx.heartbeats[0] != "rt-123" {
		t.Fatalf("heartbeats = %v", fx.heartbeats)
	}
}

func TestParseClaimKind(t *testing.T) {
	// squad
	raw := []byte(`{"task":{"id":"t1","agent_id":"a","workspace_id":"w","issue_id":"i","is_leader_task":true,"auth_token":"mat_x"}}`)
	tk, err := parseClaim(raw)
	if err != nil || tk.Kind != "squad" {
		t.Fatalf("squad: kind=%q err=%v", tk.Kind, err)
	}
	// chat
	raw = []byte(`{"task":{"id":"t1","agent_id":"a","workspace_id":"w","chat_session_id":"c","auth_token":"mat_x"}}`)
	tk, _ = parseClaim(raw)
	if tk.Kind != "chat" {
		t.Fatalf("chat kind=%q", tk.Kind)
	}
	// issue
	raw = []byte(`{"task":{"id":"t1","agent_id":"a","workspace_id":"w","issue_id":"i","auth_token":"mat_x"}}`)
	tk, _ = parseClaim(raw)
	if tk.Kind != "issue" {
		t.Fatalf("issue kind=%q", tk.Kind)
	}
	// null
	raw = []byte(`{"task":null}`)
	tk, err = parseClaim(raw)
	if err != nil || tk.TaskID != "" {
		t.Fatalf("null claim: task=%+v err=%v", tk, err)
	}
}

func TestParseClaimPopulatesAllFields(t *testing.T) {
	raw := []byte(`{"task":{
		"id":"t1","agent_id":"a","workspace_id":"ws-1","runtime_id":"rt-1",
		"issue_id":"i1","issue_identifier":"MUL-1","issue_title":"Title","issue_status":"todo",
		"chat_session_id":"","chat_message":"",
		"auth_token":"mat_x","prior_session_id":"sess-prev",
		"trigger_comment_id":"tc-1","trigger_comment_content":"do it","trigger_author_name":"Ada",
		"coalesced_comments":[{"author_name":"Bob","content":"also do that"}],
		"handoff_note":"continue from prior",
		"is_leader_task":false,
		"repos":[{"url":"https://github.com/x/y","description":"repo"}],
		"agent":{"id":"a","instructions":"be thorough"}
	}}`)
	tk, err := parseClaim(raw)
	if err != nil {
		t.Fatalf("parseClaim: %v", err)
	}
	if tk.IssueTitle != "Title" || tk.IssueIdentifier != "MUL-1" {
		t.Fatalf("issue fields: %+v", tk)
	}
	// No task_id field: RunID and TaskID both fall back to `id`.
	if tk.RunID != "t1" || tk.TaskID != "t1" {
		t.Fatalf("run/task = %q/%q, want t1/t1 (id fallback when task_id is absent)", tk.RunID, tk.TaskID)
	}
	if tk.PriorSessionID != "sess-prev" {
		t.Fatalf("prior session = %q", tk.PriorSessionID)
	}
	if tk.TriggerCommentID != "tc-1" || tk.TriggerCommentContent != "do it" || tk.TriggerAuthorName != "Ada" {
		t.Fatalf("trigger: %+v", tk)
	}
	if len(tk.CoalescedComments) != 1 || tk.CoalescedComments[0].AuthorName != "Bob" {
		t.Fatalf("coalesced: %+v", tk.CoalescedComments)
	}
	if tk.HandoffNote != "continue from prior" {
		t.Fatalf("handoff = %q", tk.HandoffNote)
	}
	if tk.RepoURL != "https://github.com/x/y" {
		t.Fatalf("repo = %q", tk.RepoURL)
	}
	if tk.AgentInstructions != "be thorough" {
		t.Fatalf("instructions = %q", tk.AgentInstructions)
	}
}

func TestComposePromptUsesPrecomposed(t *testing.T) {
	tk := Task{Prompt: "precomposed", ChatMessage: "ignored"}
	if got := ComposePrompt(tk); got != "precomposed" {
		t.Fatalf("ComposePrompt = %q, want precomposed verbatim", got)
	}
}

func TestIssuePopulatesAttachments(t *testing.T) {
	fx := newFixture(t)
	fx.issues["issue-1"] = map[string]any{
		"id": "issue-1", "title": "T", "description": "D", "status": "todo", "revision": int64(3),
		"attachments": []map[string]any{
			{"id": "att-1", "filename": "spec.pdf", "content_type": "application/pdf",
				"size_bytes": int64(10), "download_url": "/api/attachments/att-1/download"},
		},
	}
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token"}

	iss, err := c.Issue(context.Background(), task)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if iss.Revision != 3 {
		t.Fatalf("revision = %d, want 3", iss.Revision)
	}
	if len(iss.Attachments) != 1 || iss.Attachments[0].Filename != "spec.pdf" {
		t.Fatalf("attachments = %+v", iss.Attachments)
	}
	if iss.Attachments[0].DownloadURL != "/api/attachments/att-1/download" {
		t.Fatalf("download_url = %q", iss.Attachments[0].DownloadURL)
	}
}

func TestHydrateIssuePopulatesTask(t *testing.T) {
	fx := newFixture(t)
	fx.issues["issue-1"] = map[string]any{
		"id": "issue-1", "title": "Hydrated Title", "description": "D", "status": "in_progress", "revision": int64(9),
		"attachments": []map[string]any{
			{"id": "att-1", "filename": "spec.pdf", "content_type": "application/pdf",
				"size_bytes": int64(10), "download_url": "/api/attachments/att-1/download"},
		},
	}
	c := New(testConfig(fx.url()), http.DefaultClient)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token", IssueTitle: "stale"}

	out, iss, err := c.HydrateIssue(context.Background(), task)
	if err != nil {
		t.Fatalf("HydrateIssue: %v", err)
	}
	if iss.Revision != 9 {
		t.Fatalf("issue revision = %d, want 9", iss.Revision)
	}
	if out.IssueRevision != "9" {
		t.Fatalf("task IssueRevision = %q, want \"9\"", out.IssueRevision)
	}
	if out.IssueTitle != "Hydrated Title" {
		t.Fatalf("task IssueTitle = %q, want hydrated", out.IssueTitle)
	}
	if out.IssueStatus != "in_progress" {
		t.Fatalf("task IssueStatus = %q", out.IssueStatus)
	}
	if len(out.Attachments) != 1 || out.Attachments[0].Filename != "spec.pdf" {
		t.Fatalf("task attachments = %+v", out.Attachments)
	}
}

func TestHydrateIssueRequiresToken(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	_, _, err := c.HydrateIssue(context.Background(), Task{IssueID: "issue-1"})
	if !errors.Is(err, ErrTaskCredentialRequired) {
		t.Fatalf("err = %v, want ErrTaskCredentialRequired", err)
	}
}

func TestClaimLoopStart404Continues(t *testing.T) {
	fx := newFixture(t)
	fx.claimQueue = []map[string]any{taskClaim("task-gone"), taskClaim("task-good")}
	fx.startStatusByTask["task-gone"] = http.StatusNotFound

	old := claimBackoff
	claimBackoff = time.Millisecond
	defer func() { claimBackoff = old }()

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan string, 2)
	loopDone := make(chan struct{})
	defer func() {
		cancel()
		<-loopDone
	}()
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			got <- task.TaskID
			return nil
		})
	}()
	select {
	case id := <-got:
		if id != "task-good" {
			t.Fatalf("handled %q, want task-good (task-gone skipped on /start 404)", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not skip the 404 task and deliver the next one")
	}
}

func TestClaimLoopStartOtherFails(t *testing.T) {
	fx := newFixture(t)
	fx.claimQueue = []map[string]any{taskClaim("task-bad"), taskClaim("task-good")}
	fx.startStatusByTask["task-bad"] = http.StatusInternalServerError

	old := claimBackoff
	claimBackoff = time.Millisecond
	defer func() { claimBackoff = old }()

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan string, 2)
	ran := map[string]bool{}
	loopDone := make(chan struct{})
	defer func() {
		cancel()
		<-loopDone
	}()
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			ran[task.TaskID] = true
			handled <- task.TaskID
			return nil
		})
	}()
	select {
	case id := <-handled:
		if id != "task-good" {
			t.Fatalf("handled %q, want task-good", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not recover from /start failure")
	}
	if ran["task-bad"] {
		t.Fatal("handler must NOT run for a task whose /start failed")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		fx.mu.Lock()
		fail := fx.failed["task-bad"]
		fx.mu.Unlock()
		if fail != nil {
			if !strings.Contains(fail["error"].(string), "start task:") {
				t.Fatalf("fail error = %v, want 'start task:' prefix", fail["error"])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("FailTask not observed after /start failure")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestClaimLoopStart401Terminates(t *testing.T) {
	fx := newFixture(t)
	fx.claimQueue = []map[string]any{taskClaim("task-1")}
	fx.startStatusByTask["task-1"] = http.StatusUnauthorized

	old := claimBackoff
	claimBackoff = time.Millisecond
	defer func() { claimBackoff = old }()

	c := New(testConfig(fx.url()), http.DefaultClient)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, func(_ context.Context, _ Task) error { return nil })
	}()
	select {
	case err := <-done:
		if !IsAccessLost(err) {
			t.Fatalf("err = %v, want access-loss error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClaimLoop did not terminate on /start 401")
	}
}

// TestClaimLoopRejectedClaimIsFailedNotStranded pins that a deterministic
// claim rejection (identity mismatch, malformed auth_token) is reported via
// FailTask and never executed. Retrying the same claim cannot fix it: the task
// was already handed to this runtime, so treating the rejection as a transient
// poll error strands it server-side in dispatched while the loop backs off
// forever.
func TestClaimLoopRejectedClaimIsFailedNotStranded(t *testing.T) {
	fx := newFixture(t)
	misrouted := taskClaim("task-misrouted")
	misrouted["runtime_id"] = "rt-other"
	badToken := taskClaim("task-badtoken")
	badToken["auth_token"] = "not-a-task-token"
	fx.claimQueue = []map[string]any{misrouted, badToken}

	old := pollInterval
	pollInterval = 10 * time.Millisecond
	defer func() { pollInterval = old }()

	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-123"
	ctx, cancel := context.WithCancel(context.Background())
	handlerIDs := make(chan string, 4)
	loopDone := make(chan struct{})
	defer func() {
		cancel()
		<-loopDone
	}()
	go func() {
		defer close(loopDone)
		_ = c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			handlerIDs <- task.TaskID
			return nil
		})
	}()

	// FailTask runs on the PAT, so a bad task token cannot block the report.
	deadline := time.Now().Add(2 * time.Second)
	for {
		fx.mu.Lock()
		fail1, fail2 := fx.failed["task-misrouted"], fx.failed["task-badtoken"]
		fx.mu.Unlock()
		if fail1 != nil && fail2 != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rejected claims not failed in time: misrouted=%v badtoken=%v (they would stay stranded in dispatched)", fail1 != nil, fail2 != nil)
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case id := <-handlerIDs:
		t.Fatalf("handler ran for rejected claim %q", id)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestClaimIdentityMismatch(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-expected"
	task := Task{RuntimeID: "rt-other", WorkspaceID: "ws-1"}
	if err := cli.validateClaimIdentity(&task); err == nil || !strings.Contains(err.Error(), "runtime mismatch") {
		t.Fatalf("err = %v, want runtime mismatch", err)
	}
	task2 := Task{RuntimeID: "rt-expected", WorkspaceID: "ws-other"}
	if err := cli.validateClaimIdentity(&task2); err == nil || !strings.Contains(err.Error(), "workspace mismatch") {
		t.Fatalf("err = %v, want workspace mismatch", err)
	}
	task3 := Task{RuntimeID: "rt-expected", WorkspaceID: "ws-1"}
	if err := cli.validateClaimIdentity(&task3); err != nil {
		t.Fatalf("err = %v, want nil on agreement", err)
	}
}

// TestNon2xxBodyDrainedForKeepAlive pins that a failed response is drained
// (bounded) before Close, so the transport can reuse the keep-alive connection
// instead of paying a fresh TCP+TLS handshake on every failed call.
func TestNon2xxBodyDrainedForKeepAlive(t *testing.T) {
	var conns atomic.Int32
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		// Larger than the transport's read buffer so an undrained body
		// cannot be reused by accident.
		_, _ = w.Write(bytes.Repeat([]byte("x"), 64<<10))
	}))
	ts.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	ts.Start()
	defer ts.Close()

	c := New(testConfig(ts.URL), http.DefaultClient)
	cli := c.(*client)
	for i := range 2 {
		err := cli.do(context.Background(), http.MethodPost, "/api/daemon/heartbeat", "", map[string]string{}, nil)
		var ae *APIError
		if !errors.As(err, &ae) || ae.Status != http.StatusInternalServerError {
			t.Fatalf("call %d: err = %v, want a 500 APIError", i, err)
		}
	}
	if got := conns.Load(); got != 1 {
		t.Fatalf("TCP connections = %d, want 1 (an undrained error body kills keep-alive reuse)", got)
	}
}

// TestDownloadURLGuards pins download()'s URL guard behavior (unchanged):
// site-relative URLs are served by this API with the credential; absolute http
// URLs are allowed only to loopback; https is always allowed;
// protocol-relative URLs fall through the guards and fail as transport
// errors; unparseable URLs are rejected as invalid.
func TestDownloadURLGuards(t *testing.T) {
	fx := newFixture(t)
	fx.attachmentData["att-1"] = []byte("bytes")
	c := New(testConfig(fx.url()), http.DefaultClient)
	loopback := "http://" + strings.TrimPrefix(fx.url(), "http://") + "/api/attachments/att-1/download"

	cases := []struct {
		name    string
		url     string
		wantErr string // empty means the download must succeed
	}{
		{"relative", "/api/attachments/att-1/download", ""},
		{"relative unknown path", "/x", "HTTP 404"},
		{"protocol-relative", "//evil.example/x", "transport"},
		{"loopback http allowed", loopback, ""},
		{"plain http rejected", "http://evil.example/x", "insecure download URL"},
		{"https allowed", "https://127.0.0.1/x", "transport"},
		{"invalid url", "://bad", "invalid download URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := c.FetchAttachment(context.Background(),
				Task{TaskID: "task-1", AuthToken: "mat_task_token"},
				AttachmentRef{ID: "att-1", DownloadURL: tc.url, SizeBytes: 5})
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestErrorTextOmitsBody(t *testing.T) {
	fx := newFixture(t)
	fx.failNextClaim = true
	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-123"
	_, err := cli.claim(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "boom") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error text leaks body: %v", err)
	}
}
