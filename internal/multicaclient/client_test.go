package multicaclient

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
	"github.com/fayusohenson/multica-ax/internal/version"
)

func testConfig(serverURL string) config.Config {
	var cfg config.Config
	cfg.Multica.ServerURL = serverURL
	cfg.Multica.Token = "pat-token"
	cfg.Multica.WorkspaceID = "ws-1"
	cfg.Multica.BridgeName = "Multica AX"
	cfg.Multica.Provider = config.DefaultMulticaProvider
	return cfg
}

// newTestClient returns a fake server and a client registered as rt-123.
func newTestClient(t *testing.T) (*fixture, *client) {
	t.Helper()
	fx := newFixture(t)
	c := New(testConfig(fx.url()), fx.httpClient()).(*client)
	c.runtimeID = "rt-123"
	return fx, c
}

func taskClaim(id string) map[string]any {
	return map[string]any{
		"id":               id,
		"task_id":          id,
		"agent_id":         "agent-1",
		"runtime_id":       "rt-123",
		"workspace_id":     "ws-1",
		"issue_id":         "issue-1",
		"issue_identifier": "MUL-1",
		"issue_title":      "Fix the thing",
		"issue_status":     "todo",
		"auth_token":       "mat_task_token",
		"agent":            map[string]any{"id": "agent-1", "instructions": "be nice"},
	}
}

// setLoopTiming shrinks the claim-loop timing. Call it before startClaimLoop:
// cleanups run in reverse, so the loop is joined before the vars are restored.
func setLoopTiming(t *testing.T, backoff, poll time.Duration) {
	t.Helper()
	oldBackoff, oldPoll := claimBackoff, pollInterval
	claimBackoff, pollInterval = backoff, poll
	t.Cleanup(func() { claimBackoff, pollInterval = oldBackoff, oldPoll })
}

// startClaimLoop runs ClaimLoop until the test ends, sending handled tasks to
// the returned channel.
func startClaimLoop(t *testing.T, c Client, handlerErr error) (handled <-chan Task, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	tasks := make(chan Task, 8)
	res := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		res <- c.ClaimLoop(ctx, func(_ context.Context, task Task) error {
			tasks <- task
			return handlerErr
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-exited
	})
	return tasks, res
}

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the claim loop")
	}
	var zero T
	return zero
}

// eventually polls cond under the fixture lock.
func (f *fixture) eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return cond()
	}, 2*time.Second, 5*time.Millisecond, msg)
}

func TestNewDefaultHTTPClientHasTransportTimeouts(t *testing.T) {
	hc := New(testConfig("https://m.example"), nil).(*client).hc
	require.NotSame(t, http.DefaultClient, hc)
	require.Zero(t, hc.Timeout, "a blanket timeout would kill the long-poll claim")
	tr, ok := hc.Transport.(*http.Transport)
	require.True(t, ok)
	require.NotNil(t, tr.DialContext)
	require.NotZero(t, tr.TLSHandshakeTimeout)
	require.NotZero(t, tr.ResponseHeaderTimeout)
	require.NotZero(t, tr.IdleConnTimeout)
}

func TestRegister(t *testing.T) {
	for _, tc := range []struct {
		name         string
		provider     string
		daemonID     string
		extraRuntime bool
		wantDaemonID string
		wantErr      bool
	}{
		{name: "explicit daemon id", provider: config.DefaultMulticaProvider, daemonID: "daemon-1", wantDaemonID: "daemon-1"},
		{name: "derived daemon id", provider: config.DefaultMulticaProvider, wantDaemonID: DaemonID("ws-1", "Multica AX")},
		// A configured provider re-registers onto that identity's runtime row.
		{name: "configured provider", provider: "Custom_Provider", daemonID: "d", wantDaemonID: "d"},
		{name: "unexpected runtime count", provider: config.DefaultMulticaProvider, daemonID: "d", extraRuntime: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newFixture(t)
			fx.registerExtraRuntime = tc.extraRuntime
			cfg := testConfig(fx.url())
			cfg.Multica.Provider = tc.provider
			c := New(cfg, fx.httpClient())

			id, err := c.Register(context.Background(), RegisterRequest{WorkspaceID: "ws-1", DaemonID: tc.daemonID, DeviceName: "dev"})
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "rt-123", id)
			require.Equal(t, "rt-123", c.RuntimeID())
			require.Equal(t, tc.wantDaemonID, fx.registerBody["daemon_id"])
			require.Equal(t, version.MulticaCLI, fx.registerBody["cli_version"])
			rt := fx.registerBody["runtimes"].([]any)[0].(map[string]any)
			require.Equal(t, tc.provider, rt["type"])
			require.Equal(t, "cloud", rt["runtime_mode"])
		})
	}
}

// The claim's `id` is the run ID; `task_id` routes the task lifecycle calls.
func TestClaimLoopStartsAndHandlesTaskByTaskID(t *testing.T) {
	fx, c := newTestClient(t)
	payload := taskClaim("run-1")
	payload["task_id"] = "task-9"
	fx.claimQueue = []map[string]any{payload}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c, nil)

	task := recv(t, handled)
	require.Equal(t, "run-1", task.RunID)
	require.Equal(t, "task-9", task.TaskID)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, []string{"task-9"}, fx.started)
}

// Only claim errors escalate the backoff: an empty poll or a rejected claim
// in between two 500s resets it, so the second 500 waits the base delay.
func TestClaimLoopRoundTripResetsErrorBackoff(t *testing.T) {
	misrouted := taskClaim("task-misrouted")
	misrouted["runtime_id"] = "rt-other"
	for name, queue := range map[string][]map[string]any{
		"empty poll":     nil,
		"rejected claim": {misrouted},
	} {
		t.Run(name, func(t *testing.T) {
			fx, c := newTestClient(t)
			// Claims: #1 500, #2 empty or rejected, #3 500, #4 next poll.
			fx.failClaimAt = map[int]bool{1: true, 3: true}
			fx.claimQueue = queue
			setLoopTiming(t, 100*time.Millisecond, 5*time.Millisecond)
			startClaimLoop(t, c, nil)

			fx.eventually(t, func() bool { return len(fx.claimTimes) >= 4 }, "claim polls")
			fx.mu.Lock()
			gap := fx.claimTimes[3].Sub(fx.claimTimes[2])
			fx.mu.Unlock()
			require.Less(t, gap, 3*claimBackoff/2)
		})
	}
}

func TestClaimLoopRecoversFromClaimError(t *testing.T) {
	fx, c := newTestClient(t)
	fx.failClaimAt = map[int]bool{1: true}
	fx.claimQueue = []map[string]any{taskClaim("task-1")}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c, nil)

	require.Equal(t, "task-1", recv(t, handled).TaskID)
}

func TestClaimLoopFailsTaskOnHandlerError(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("task-1")}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	startClaimLoop(t, c, errors.New("handler explode"))

	fx.eventually(t, func() bool { return fx.failed["task-1"]["error"] == "handler explode" }, "FailTask after handler error")
}

// A /start 404 skips the task; any other /start failure fails it. Neither
// runs the handler.
func TestClaimLoopStartFailure(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("task-gone"), taskClaim("task-bad"), taskClaim("task-good")}
	fx.startStatusByTask["task-gone"] = http.StatusNotFound
	fx.startStatusByTask["task-bad"] = http.StatusInternalServerError
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c, nil)

	require.Equal(t, "task-good", recv(t, handled).TaskID)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Contains(t, fx.failed["task-bad"]["error"], "start task:")
	require.NotContains(t, fx.failed, "task-gone")
}

// A rejected claim cannot be fixed by re-polling, so it is failed (on the user
// token, which a bad task token cannot block) rather than left dispatched.
func TestClaimLoopFailsRejectedClaims(t *testing.T) {
	fx, c := newTestClient(t)
	misrouted := taskClaim("task-misrouted")
	misrouted["runtime_id"] = "rt-other"
	badToken := taskClaim("task-badtoken")
	badToken["auth_token"] = "not-a-task-token"
	fx.claimQueue = []map[string]any{misrouted, badToken, taskClaim("task-good")}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c, nil)

	require.Equal(t, "task-good", recv(t, handled).TaskID, "rejected claims must not reach the handler")
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Contains(t, fx.failed, "task-misrouted")
	require.Contains(t, fx.failed, "task-badtoken")
}

func TestClaimLoopTerminatesOnAccessLoss(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fixture)
	}{
		{"claim 401", func(fx *fixture) { fx.claimStatus = http.StatusUnauthorized }},
		{"start 401", func(fx *fixture) {
			fx.claimQueue = []map[string]any{taskClaim("task-1")}
			fx.startStatusByTask["task-1"] = http.StatusUnauthorized
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, c := newTestClient(t)
			tc.setup(fx)
			setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
			_, result := startClaimLoop(t, c, nil)

			require.True(t, IsAccessLost(recv(t, result)))
		})
	}
}

func TestClaimLoopReturnsCtxErrOnCancel(t *testing.T) {
	_, c := newTestClient(t)
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- c.ClaimLoop(ctx, func(context.Context, Task) error { return nil }) }()
	time.Sleep(20 * time.Millisecond)
	cancel()

	require.ErrorIs(t, recv(t, result), context.Canceled)
}

func TestClaimLoopEmptyPollsUseFixedInterval(t *testing.T) {
	fx, c := newTestClient(t)
	setLoopTiming(t, time.Second, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.ClaimLoop(ctx, func(context.Context, Task) error { return nil })
	}()
	time.Sleep(45 * time.Millisecond)
	cancel()
	<-done

	fx.mu.Lock()
	defer fx.mu.Unlock()
	// ~4 polls at a fixed 10ms cadence; an escalating delay would yield ~2.
	require.GreaterOrEqual(t, fx.claimRequests, 3)
}

func TestValidateClaimIdentity(t *testing.T) {
	c := &client{runtimeID: "rt-1", wsID: "ws-1"}
	for _, tc := range []struct {
		task    Task
		wantErr string
	}{
		{Task{RuntimeID: "rt-other", WorkspaceID: "ws-1"}, "runtime mismatch"},
		{Task{RuntimeID: "rt-1", WorkspaceID: "ws-other"}, "workspace mismatch"},
		{Task{RuntimeID: "rt-1", WorkspaceID: "ws-1"}, ""},
		{Task{}, ""},
	} {
		err := c.validateClaimIdentity(tc.task)
		if tc.wantErr == "" {
			require.NoError(t, err)
			continue
		}
		require.ErrorIs(t, err, errClaimRejected)
		require.ErrorContains(t, err, tc.wantErr)
	}
}

func TestAPIErrorOmitsBody(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimStatus = http.StatusUnauthorized

	_, err := c.claim(context.Background())
	var ae *APIError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusUnauthorized, ae.Status)
	require.True(t, IsAccessLost(err))
	require.False(t, IsNotFound(err))
	require.NotContains(t, err.Error(), "boom")
	require.NotContains(t, err.Error(), "secret")
	require.NotContains(t, err.Error(), fx.url())
}

func TestPostTranscript(t *testing.T) {
	fx, c := newTestClient(t)
	err := c.PostTranscript(context.Background(), Task{TaskID: "task-1"}, TranscriptMessage{
		Type: "text", Content: "hello", Seq: 7, IdempotencyKey: "opencode:evt-1", CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	msgs := fx.transcripts["task-1"]
	require.Len(t, msgs, 1)
	require.Equal(t, "opencode:evt-1", msgs[0]["idempotency_key"])
	require.InDelta(t, 7, msgs[0]["seq"], 0)
	require.Equal(t, "hello", msgs[0]["content"])
	require.NotContains(t, msgs[0], "tool")
	require.Contains(t, msgs[0], "created_at")
}

// The provider session reaches Multica as its resume pointer: pinned mid-run,
// then on completion and failure.
func TestTaskSessionReported(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()
	task := Task{TaskID: "task-1", SessionID: "sess-1"}

	require.NoError(t, c.PinTaskSession(ctx, task))
	require.NoError(t, c.CompleteTask(ctx, task, "done"))
	require.NoError(t, c.FailTask(ctx, task, "boom"))
	require.NoError(t, c.PinTaskSession(ctx, Task{TaskID: "task-2"}), "no session is a no-op")

	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, map[string]any{"session_id": "sess-1"}, fx.taskBodies["task-1/session"])
	require.Equal(t, map[string]any{"output": "done", "session_id": "sess-1"}, fx.taskBodies["task-1/complete"])
	require.Equal(t, "sess-1", fx.failed["task-1"]["session_id"])
	require.NotContains(t, fx.taskBodies, "task-2/session")
}

func TestSetIssueStatus(t *testing.T) {
	fx, c := newTestClient(t)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token"}

	require.NoError(t, c.SetIssueStatus(context.Background(), task, "in_review", " 7 "))
	require.Len(t, fx.issueStatusSet, 1)
	require.Equal(t, "in_review", fx.issueStatusSet[0]["status"])
	require.InDelta(t, 7, fx.issueStatusSet[0]["expected_revision"], 0)

	for _, marker := range []string{"", "0", "-1", "abc"} {
		require.ErrorIs(t, c.SetIssueStatus(context.Background(), task, "done", marker), ErrRevisionMarkerRequired, "marker %q", marker)
	}
}

func TestPostComment(t *testing.T) {
	fx, c := newTestClient(t)
	task := Task{IssueID: "issue-1", AuthToken: "mat_token"}

	outcomes, err := c.PostComment(context.Background(), task, "@agent hello")
	require.NoError(t, err)
	require.Equal(t, []TriggerOutcome{{TargetType: "agent", TargetID: "a1", Status: "ok"}}, outcomes)

	task.TriggerCommentID = "parent-1"
	_, err = c.PostComment(context.Background(), task, "reply")
	require.NoError(t, err)

	require.Len(t, fx.comments, 2)
	require.Equal(t, "@agent hello", fx.comments[0]["content"])
	require.NotContains(t, fx.comments[0], "parent_id")
	require.Equal(t, "parent-1", fx.comments[1]["parent_id"])
}

func TestTaskScopedCallsRequireTaskToken(t *testing.T) {
	_, c := newTestClient(t)
	ctx := context.Background()
	task := Task{TaskID: "task-1", IssueID: "issue-1"}
	for name, call := range map[string]func() error{
		"HydrateIssue":          func() error { _, err := c.HydrateIssue(ctx, task); return err },
		"PostComment":           func() error { _, err := c.PostComment(ctx, task, "x"); return err },
		"SetIssueStatus":        func() error { return c.SetIssueStatus(ctx, task, "done", "1") },
		"RecordSquadEvaluation": func() error { return c.RecordSquadEvaluation(ctx, task, Evaluation{}) },
		"GetAttachment":         func() error { _, err := c.GetAttachment(ctx, task, "att-1"); return err },
		"FetchAttachment":       func() error { _, err := c.FetchAttachment(ctx, task, AttachmentRef{ID: "att-1"}); return err },
		"UploadAttachment":      func() error { _, err := c.UploadAttachment(ctx, task, "a.txt", []byte("a")); return err },
	} {
		require.ErrorIs(t, call(), ErrTaskCredentialRequired, name)
	}
}

func TestHydrateIssue(t *testing.T) {
	fx, c := newTestClient(t)
	fx.issues["issue-1"] = map[string]any{
		"id": "issue-1", "title": "Hydrated Title", "description": "D", "status": "in_progress", "revision": 9,
		"attachments": []map[string]any{{
			"id": "att-1", "filename": "spec.pdf", "content_type": "application/pdf",
			"size_bytes": 10, "download_url": "/api/attachments/att-1/download",
		}},
	}

	task, err := c.HydrateIssue(context.Background(), Task{IssueID: "issue-1", AuthToken: "mat_token", IssueTitle: "stale"})
	require.NoError(t, err)
	wantRefs := []AttachmentRef{{
		ID: "att-1", Filename: "spec.pdf", ContentType: "application/pdf",
		SizeBytes: 10, DownloadURL: "/api/attachments/att-1/download",
	}}
	require.Equal(t, "9", task.IssueRevision)
	require.Equal(t, "Hydrated Title", task.IssueTitle)
	require.Equal(t, "in_progress", task.IssueStatus)
	require.Equal(t, wantRefs, task.Attachments)
}

func TestGetAttachment(t *testing.T) {
	fx, c := newTestClient(t)
	fx.attachmentMeta["att-1"] = map[string]any{"id": "att-1", "size_bytes": 99, "download_url": "/api/attachments/att-1/download"}
	task := Task{AuthToken: "mat_token"}

	ref, err := c.GetAttachment(context.Background(), task, "att-1")
	require.NoError(t, err)
	require.Equal(t, AttachmentRef{ID: "att-1", SizeBytes: 99, DownloadURL: "/api/attachments/att-1/download"}, ref)
	require.Equal(t, []string{"Bearer mat_token"}, fx.attachmentAuth)

	_, err = c.GetAttachment(context.Background(), task, "missing")
	require.True(t, IsNotFound(err), "err = %v", err)
}

func TestFetchAttachment(t *testing.T) {
	const downloadURL = "/api/attachments/att-1/download"
	hello := []byte("hello world")
	for _, tc := range []struct {
		name          string
		meta          map[string]any
		data          []byte
		ref           AttachmentRef
		want          []byte
		wantErr       error
		wantNotFound  bool
		wantDownloads int
	}{
		{
			name:          "declared ref downloads with task token",
			data:          hello,
			ref:           AttachmentRef{ID: "att-1", DownloadURL: downloadURL, SizeBytes: 11},
			want:          hello,
			wantDownloads: 1,
		},
		{
			name:          "metadata resolved when url missing",
			meta:          map[string]any{"id": "att-1", "size_bytes": 11, "download_url": downloadURL},
			data:          hello,
			ref:           AttachmentRef{ID: "att-1", NeedsMetadata: true},
			want:          hello,
			wantDownloads: 1,
		},
		{
			name:    "declared oversize rejected before download",
			data:    hello,
			ref:     AttachmentRef{ID: "att-1", DownloadURL: downloadURL, SizeBytes: 10 << 20},
			wantErr: ErrAttachmentOversize,
		},
		{
			name:          "unknown size capped while reading",
			meta:          map[string]any{"id": "att-1", "size_bytes": 0, "download_url": downloadURL},
			data:          bytes.Repeat([]byte("x"), maxAttachmentBytes+1),
			ref:           AttachmentRef{ID: "att-1", DownloadURL: downloadURL},
			wantErr:       ErrAttachmentOversize,
			wantDownloads: 1,
		},
		{
			name:          "missing attachment",
			ref:           AttachmentRef{ID: "att-1", DownloadURL: downloadURL, SizeBytes: 10},
			wantNotFound:  true,
			wantDownloads: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, c := newTestClient(t)
			if tc.meta != nil {
				fx.attachmentMeta["att-1"] = tc.meta
			}
			if tc.data != nil {
				fx.attachmentData["att-1"] = tc.data
			}

			data, err := c.FetchAttachment(context.Background(), Task{AuthToken: "mat_task_token"}, tc.ref)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantNotFound:
				require.True(t, IsNotFound(err), "err = %v", err)
			default:
				require.NoError(t, err)
				require.Equal(t, tc.want, data)
			}
			require.Len(t, fx.downloadAuth, tc.wantDownloads)
			for _, auth := range append(fx.downloadAuth, fx.attachmentAuth...) {
				require.Equal(t, "Bearer mat_task_token", auth)
			}
		})
	}
}

// Relative URLs are served by this API; absolute http is allowed only to
// loopback; protocol-relative URLs fail as transport
// errors.
func TestDownloadURLGuards(t *testing.T) {
	fx, c := newTestClient(t)
	fx.attachmentData["att-1"] = []byte("bytes")

	for _, tc := range []struct {
		name    string
		url     string
		wantErr string
	}{
		{"relative", "/api/attachments/att-1/download", ""},
		{"relative unknown path", "/x", "HTTP 404"},
		{"protocol-relative", "//evil.example/x", "transport"},
		{"loopback http allowed", fx.url() + "/api/attachments/att-1/download", ""},
		{"plain http rejected", "http://evil.example/x", "insecure download URL"},
		{"cluster Service http rejected", "http://multica.multica.svc/x", "insecure download URL"},
		{"https allowed", "https://127.0.0.1/x", "transport"},
		{"invalid url", "://bad", "invalid download URL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := c.FetchAttachment(context.Background(),
				Task{AuthToken: "mat_task_token"},
				AttachmentRef{ID: "att-1", DownloadURL: tc.url, SizeBytes: 5})
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestCheckRedirect(t *testing.T) {
	for target, want := range map[string]string{
		"https://bucket.example/x":         "",
		"http://127.0.0.1:9000/":           "",
		"http://multica.multica.svc:9000/": "insecure redirect",
		"http://169.254.169.254/latest":    "insecure redirect",
		"http://bucket.example/x":          "insecure redirect",
	} {
		req, err := http.NewRequest(http.MethodGet, target, nil)
		require.NoError(t, err)
		err = checkRedirect(req, []*http.Request{req})
		if want == "" {
			require.NoErrorf(t, err, "%s", target)
		} else {
			require.ErrorContainsf(t, err, want, "%s", target)
		}
	}
}

func TestUploadAttachment(t *testing.T) {
	fx, c := newTestClient(t)

	id, err := c.UploadAttachment(context.Background(), Task{TaskID: "task-1", AuthToken: "mat_task_token"},
		"evil\r\nname\x00.csv", []byte("a,b\n1,2\n"))
	require.NoError(t, err)
	require.Equal(t, "att-new", id)
	require.Equal(t, []uploadRecord{{
		filename:    "evilname.csv",
		name:        "evilname.csv",
		taskID:      "task-1",
		auth:        "Bearer mat_task_token",
		workspaceID: "ws-1",
		data:        []byte("a,b\n1,2\n"),
	}}, fx.uploads)
}

func TestUploadAttachmentErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		setup  func(*fixture)
		status int
	}{
		{"empty id", func(fx *fixture) { fx.uploadEmptyID = true }, 0},
		{"refused", func(fx *fixture) { fx.uploadStatus = http.StatusForbidden }, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, c := newTestClient(t)
			tc.setup(fx)
			_, err := c.UploadAttachment(context.Background(), Task{TaskID: "task-1", AuthToken: "mat_token"}, "a.txt", []byte("a"))
			require.Error(t, err)
			require.Equal(t, tc.status, apiStatus(err))
			require.NotContains(t, err.Error(), "secret")
		})
	}
}

func TestSanitizeUploadName(t *testing.T) {
	require.Equal(t, "attachment", sanitizeUploadName(" \r\n "))
	require.Equal(t, "a b.txt", sanitizeUploadName("a b.txt"))
}

func TestTaskStatus(t *testing.T) {
	fx, c := newTestClient(t)
	// A '%' must be escaped exactly once; a double escape is a different ID.
	const id = "task%id"
	fx.statusByTask[id] = "running"

	status, err := c.TaskStatus(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, "running", status)
	require.Equal(t, []string{"/api/daemon/tasks/task%25id/status"}, fx.statusRequests)

	_, err = c.TaskStatus(context.Background(), "deleted")
	require.True(t, IsNotFound(err), "a deleted task must surface as 404, got %v", err)
}

func TestHeartbeat(t *testing.T) {
	fx, c := newTestClient(t)

	ack, err := c.Heartbeat(context.Background())
	require.NoError(t, err)
	require.Equal(t, HeartbeatAck{}, ack)

	fx.pendingModelListID = "req-9"
	fx.runtimeGone = true
	ack, err = c.Heartbeat(context.Background())
	require.NoError(t, err)
	require.Equal(t, "req-9", ack.PendingModelList.ID)
	require.True(t, ack.RuntimeGone)
	require.Equal(t, []string{"rt-123", "rt-123"}, fx.heartbeats)

	c.runtimeID = ""
	_, err = c.Heartbeat(context.Background())
	require.Error(t, err)
}

func TestReportModelList(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()

	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-1",
		[]ModelEntry{{ID: "litellm/z-ai/glm-5.3-flash", Label: "GLM", Default: true}, {ID: "m2", Label: "M2"}}, true, ""))
	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-2", nil, true, ""))
	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-3", nil, false, "no agent"))

	require.Equal(t, []map[string]any{
		{"status": "completed", "supported": true, "models": []any{
			map[string]any{"id": "litellm/z-ai/glm-5.3-flash", "label": "GLM", "default": true},
			map[string]any{"id": "m2", "label": "M2"},
		}},
		{"status": "completed", "supported": true, "models": []any{}},
		{"status": "failed", "supported": false, "error": "no agent"},
	}, fx.modelReports)
}

func TestResolveSkillBundle(t *testing.T) {
	fx, c := newTestClient(t)
	fx.skillBundles["s1"] = map[string]any{
		"id": "s1", "source": "workspace", "name": "review", "hash": "h1", "content": "# Review",
		"files": []any{map[string]any{"path": "a.txt", "content": "x", "sha256": "deadbeef"}},
	}
	task := Task{TaskID: "task-1", RuntimeID: "rt-123"}

	skill, err := c.ResolveSkillBundle(context.Background(), task, SkillRef{ID: "s1", Source: "workspace", Name: "review", Hash: "h1"})
	require.NoError(t, err)
	require.Equal(t, Skill{
		ID: "s1", Source: "workspace", Name: "review", Hash: "h1", Content: "# Review",
		Files: []SkillFile{{Path: "a.txt", Content: "x", SHA256: "deadbeef"}},
	}, skill)

	_, err = c.ResolveSkillBundle(context.Background(), task, SkillRef{ID: "gone"})
	require.Error(t, err)
	require.Equal(t, []string{"s1", "gone"}, fx.skillResolveIDs)

	// A claim without a runtime ID resolves under the registered runtime.
	_, err = c.ResolveSkillBundle(context.Background(), Task{TaskID: "task-1"}, SkillRef{ID: "s1"})
	require.NoError(t, err)
	require.Equal(t, "/api/daemon/runtimes/rt-123/tasks/task-1/skill-bundles/resolve", fx.skillResolvePaths[2])
}

func TestWorkspaceReadable(t *testing.T) {
	fx, c := newTestClient(t)
	fx.workingAgentsBody = `{"agents":[{"id":"a1"}]}`
	require.NoError(t, c.WorkspaceReadable(context.Background()))
	require.Equal(t, "Bearer pat-token", fx.workingAgentsAuth)
	require.Equal(t, "ws-1", fx.workingAgentsWS)

	fx.workingAgentsStatus = http.StatusForbidden
	fx.workingAgentsBody = `{"error":"secret-pat-should-not-echo"}`
	err := c.WorkspaceReadable(context.Background())
	require.True(t, IsAccessLost(err))
	require.NotContains(t, err.Error(), "secret-pat-should-not-echo")
	require.NotContains(t, err.Error(), fx.url())

	fx.close()
	err = c.WorkspaceReadable(context.Background())
	require.ErrorContains(t, err, "transport failed")
	require.NotEqual(t, "multica: transport failed", err.Error(), "the cause is kept for debugging")
	require.NotContains(t, err.Error(), fx.url())
}

// A failed response is drained before Close so the keep-alive connection is
// reused instead of paying a fresh handshake on every failed call.
func TestNon2xxBodyDrainedForKeepAlive(t *testing.T) {
	var conns atomic.Int32
	ln := pipenet.Listen()
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			// Larger than the transport's read buffer.
			_, _ = w.Write(bytes.Repeat([]byte("x"), 64<<10))
		}),
		ConnState: func(_ net.Conn, s http.ConnState) {
			if s == http.StateNew {
				conns.Add(1)
			}
		},
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	c := New(testConfig(fixtureURL), &http.Client{Transport: &http.Transport{DialContext: ln.DialContext}}).(*client)
	for range 2 {
		err := c.do(context.Background(), http.MethodPost, "/api/daemon/heartbeat", "", map[string]string{}, nil)
		require.Equal(t, http.StatusInternalServerError, apiStatus(err))
	}
	require.Equal(t, int32(1), conns.Load())
}

func TestIsAccessLost(t *testing.T) {
	for status, want := range map[int]bool{
		http.StatusUnauthorized:        true,
		http.StatusForbidden:           true,
		http.StatusNotFound:            true,
		http.StatusInternalServerError: false,
	} {
		require.Equal(t, want, IsAccessLost(&APIError{Status: status}), status)
	}
	require.False(t, IsAccessLost(errors.New("multica: transport failed")))
	require.Equal(t, "multica: GET /x returned HTTP 404", (&APIError{Status: 404, Method: "GET", Path: "/x"}).Error())
}
