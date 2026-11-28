package multicaclient

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
	"github.com/fayusohenson/multica-ax/internal/version"
)

func testSettings(serverURL string) Settings {
	return Settings{ServerURL: serverURL, Token: "pat-token", WorkspaceID: "ws-1"}
}

// newTestClient returns a fake server and a client registered as rt-123.
func newTestClient(t *testing.T) (*fixture, *client) {
	t.Helper()
	fx := newFixture(t)
	a := New(testSettings(fx.url()), fx.httpClient()).(*api)
	return fx, &client{api: a, runtimes: []RegisteredRuntime{{ID: "rt-123", Profile: "p", Provider: "opencode"}}, wake: make(chan struct{}, 1)}
}

func taskClaim(id string) map[string]any {
	return map[string]any{
		"id":               id,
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
func startClaimLoop(t *testing.T, c Client) (handled <-chan Task, result <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	tasks := make(chan Task, 8)
	res := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		res <- c.ClaimLoop(ctx, ClaimHooks{Handle: func(_ context.Context, task Task, release func()) {
			release()
			tasks <- task
		}})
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

func TestDefaultHTTPClientBoundsTransportPhases(t *testing.T) {
	hc := newHTTPClient()
	require.Zero(t, hc.Timeout, "a blanket timeout would kill the long-poll claim")
	tr, ok := hc.Transport.(*http.Transport)
	require.True(t, ok)
	require.NotZero(t, tr.TLSHandshakeTimeout)
	require.NotZero(t, tr.ResponseHeaderTimeout)
	require.NotZero(t, tr.IdleConnTimeout)
}

// testRegistrations are two hosts, one with three runtimes.
var testRegistrations = []identity.Host{
	{Profile: "claude", DaemonID: "daemon-claude", DeviceName: "Claude Host", Runtimes: []identity.Runtime{
		{Harness: agentapi.HarnessClaudeCode, Name: "Claude Code", Provider: "claude"},
		{Harness: agentapi.HarnessCodex, Name: "Codex", Provider: "codex"},
		{Harness: agentapi.HarnessOpenCode, Name: "OpenCode", Provider: "opencode"},
	}},
	{Profile: "codex", DaemonID: "daemon-codex", DeviceName: "codex", Runtimes: []identity.Runtime{
		{Harness: agentapi.HarnessCodex, Name: "Codex", Provider: "codex"},
	}},
}

func TestRegister(t *testing.T) {
	fx := newFixture(t)
	const claudeDaemon, codexDaemon = "daemon-claude", "daemon-codex"
	fx.registerIDs = map[string]string{
		claudeDaemon + "/claude":   "rt-cc",
		claudeDaemon + "/codex":    "rt-cx",
		claudeDaemon + "/opencode": "rt-oc",
		codexDaemon + "/codex":     "rt-codex",
	}
	c := New(testSettings(fx.url()), fx.httpClient())

	registered, err := c.Register(context.Background(), testRegistrations)
	require.NoError(t, err)
	want := []RegisteredRuntime{
		{ID: "rt-cc", Profile: "claude", Harness: agentapi.HarnessClaudeCode, Provider: "claude"},
		{ID: "rt-cx", Profile: "claude", Harness: agentapi.HarnessCodex, Provider: "codex"},
		{ID: "rt-oc", Profile: "claude", Harness: agentapi.HarnessOpenCode, Provider: "opencode"},
		{ID: "rt-codex", Profile: "codex", Harness: agentapi.HarnessCodex, Provider: "codex"},
	}
	require.Equal(t, want, registered.Runtimes())

	require.Len(t, fx.registerBodies, 2)

	first := fx.registerBodies[0]
	require.Equal(t, claudeDaemon, first["daemon_id"])
	require.Equal(t, "ws-1", first["workspace_id"])
	require.Equal(t, "Claude Host", first["device_name"])
	require.Equal(t, version.MulticaCLI, first["cli_version"])
	require.Equal(t, []any{
		map[string]any{"name": "Claude Code", "type": "claude", "status": "online", "runtime_mode": "cloud"},
		map[string]any{"name": "Codex", "type": "codex", "status": "online", "runtime_mode": "cloud"},
		map[string]any{"name": "OpenCode", "type": "opencode", "status": "online", "runtime_mode": "cloud"},
	}, first["runtimes"])
	for _, rt := range first["runtimes"].([]any) {
		require.NotRegexp(t, `\)\s*$`, rt.(map[string]any)["name"], "Multica parses a trailing (part) as the hostname")
	}

	second := fx.registerBodies[1]
	require.Equal(t, codexDaemon, second["daemon_id"])
	require.Equal(t, "codex", second["device_name"])
	require.Len(t, second["runtimes"], 1)
}

func TestRegisterRequiresEveryProvider(t *testing.T) {
	fx := newFixture(t)
	fx.registerDrop = "codex"
	c := New(testSettings(fx.url()), fx.httpClient())

	_, err := c.Register(context.Background(), testRegistrations)
	require.ErrorContains(t, err, `profile "claude"`)
	require.ErrorContains(t, err, "no codex runtime")
}

func TestRegisterRequiresRuntimeID(t *testing.T) {
	fx := newFixture(t)
	fx.registerIDs = map[string]string{"daemon-p/codex": ""}
	c := New(testSettings(fx.url()), fx.httpClient())

	_, err := c.Register(context.Background(), []identity.Host{{
		Profile: "p", DaemonID: "daemon-p", DeviceName: "p",
		Runtimes: []identity.Runtime{{Harness: agentapi.HarnessCodex, Name: "Codex", Provider: "codex"}},
	}})
	require.ErrorContains(t, err, "invalid runtime registration response")

	_, err = c.Register(context.Background(), nil)
	require.Error(t, err, "a client always serves at least one runtime")
}

// One round polls every runtime; a claim keeps its runtime, an empty one
// gets the polled runtime's, and a claim for an unregistered runtime is
// failed.
func TestClaimLoopPollsEachRuntime(t *testing.T) {
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a", Provider: "codex"})
	native := taskClaim("task-native")
	native["runtime_id"] = "rt-a"
	unrouted := taskClaim("task-unrouted")
	delete(unrouted, "runtime_id")
	unknown := taskClaim("task-unknown")
	unknown["runtime_id"] = "rt-unknown"
	fx.claimQueue = []map[string]any{native, unknown, unrouted}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c)

	require.Equal(t, "rt-a", recv(t, handled).RuntimeID)
	got := recv(t, handled)
	require.Equal(t, "task-unrouted", got.TaskID)
	require.Equal(t, "rt-123", got.RuntimeID, "polled by rt-123 after the rejected claim on rt-a")
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, []string{
		"/api/daemon/runtimes/rt-123/tasks/claim",
		"/api/daemon/runtimes/rt-a/tasks/claim",
		"/api/daemon/runtimes/rt-123/tasks/claim",
	}, fx.claimPaths[:3])
	require.Contains(t, fx.failed, "task-unknown")
}

// A deleted runtime ends the loop even while other runtimes remain, so the
// restart re-registers every runtime.
func TestClaimLoopEndsOnGoneRuntime(t *testing.T) {
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a"})
	fx.goneRuntimes = map[string]bool{"rt-a": true}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	_, result := startClaimLoop(t, c)

	err := recv(t, result)
	require.True(t, IsNotFound(err))
	require.True(t, IsAccessLost(err))
	require.ErrorContains(t, err, "rt-a")
}

// The claim's `id` is both the run ID and the task lifecycle routing key.
func TestClaimLoopStartsAndHandlesTask(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("run-1")}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c)

	task := recv(t, handled)
	require.Equal(t, "run-1", task.TaskID)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, []string{"run-1"}, fx.started)
}

// The start echoes runtime and dispatch time when the claim has them, and
// stays empty otherwise.
func TestStartTaskBody(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()

	require.NoError(t, c.StartTask(ctx, &Task{TaskID: "task-1", RuntimeID: "rt-123", DispatchedAt: "2026-11-25T10:00:00.123456789Z"}))
	require.NoError(t, c.StartTask(ctx, &Task{TaskID: "task-2"}))
	require.Equal(t, map[string]any{"runtime_id": "rt-123", "dispatched_at": "2026-11-25T10:00:00.123456789Z"}, fx.startBodies["task-1"])
	require.Equal(t, map[string]any{}, fx.startBodies["task-2"])
}

func TestRequestsCarryClientCapabilities(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()

	c.Heartbeat(ctx)
	require.NoError(t, c.StartTask(ctx, &Task{TaskID: "task-1"}))
	_, err := c.UploadAttachment(ctx, Task{TaskID: "task-1", AuthToken: "mat_x"}, "a.txt", []byte("x"))
	require.NoError(t, err)
	want := "coalesced-comments-v1,skill-bundles-v1,source_context_quick_create_v1,doc-comment-v1,joined-wakeups-v1"
	require.Equal(t, []string{want, want, want}, fx.capabilities)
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
			startClaimLoop(t, c)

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
	handled, _ := startClaimLoop(t, c)

	require.Equal(t, "task-1", recv(t, handled).TaskID)
}

// A /start 404 or 409 (another claim won) skips the task; any other /start
// failure fails it. None runs the handler.
func TestClaimLoopStartFailure(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("task-gone"), taskClaim("task-stale"), taskClaim("task-bad"), taskClaim("task-good")}
	fx.startStatusByTask["task-gone"] = http.StatusNotFound
	fx.startStatusByTask["task-stale"] = http.StatusConflict
	fx.startStatusByTask["task-bad"] = http.StatusInternalServerError
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	handled, _ := startClaimLoop(t, c)

	require.Equal(t, "task-good", recv(t, handled).TaskID)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Contains(t, fx.failed["task-bad"]["error"], "start task:")
	require.NotContains(t, fx.failed, "task-gone")
	require.NotContains(t, fx.failed, "task-stale")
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
	handled, _ := startClaimLoop(t, c)

	require.Equal(t, "task-good", recv(t, handled).TaskID, "rejected claims must not reach the handler")
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Contains(t, fx.failed, "task-misrouted")
	require.Contains(t, fx.failed, "task-badtoken")
}

// With the wake socket up, a rejected claim is followed by the next claim at
// the short poll interval, not the stretched wake poll.
func TestClaimLoopPollsPromptlyAfterRejectedClaim(t *testing.T) {
	fx, c := newTestClient(t)
	misrouted := taskClaim("task-misrouted")
	misrouted["runtime_id"] = "rt-other"
	fx.claimQueue = []map[string]any{misrouted, taskClaim("task-good")}
	oldWakePoll := wakePollInterval
	wakePollInterval = time.Hour
	t.Cleanup(func() { wakePollInterval = oldWakePoll })
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	c.wakeUp.Store(true)
	handled, _ := startClaimLoop(t, c)

	require.Equal(t, "task-good", recv(t, handled).TaskID)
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
			_, result := startClaimLoop(t, c)

			require.True(t, IsAccessLost(recv(t, result)))
		})
	}
}

func TestClaimLoopReturnsCtxErrOnCancel(t *testing.T) {
	fx, c := newTestClient(t)
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- c.ClaimLoop(ctx, ClaimHooks{Handle: func(context.Context, Task, func()) {}}) }()
	fx.eventually(t, func() bool { return fx.claimRequests >= 1 }, "claim poll")
	cancel()

	require.ErrorIs(t, recv(t, result), context.Canceled)
}

// Empty polls repeat at pollInterval; escalating claimBackoff (1s) would
// not reach four polls before the 2s deadline.
func TestClaimLoopEmptyPollsUseFixedInterval(t *testing.T) {
	fx, c := newTestClient(t)
	setLoopTiming(t, time.Second, 10*time.Millisecond)
	startClaimLoop(t, c)

	fx.eventually(t, func() bool { return fx.claimRequests >= 4 }, "empty polls at the fixed interval")
}

func TestValidateClaimIdentity(t *testing.T) {
	c := &client{api: &api{wsID: "ws-1"}, runtimes: []RegisteredRuntime{{ID: "rt-0", Profile: "o"}, {ID: "rt-1", Profile: "p"}}}
	for _, tc := range []struct {
		task    Task
		wantErr string
	}{
		{Task{RuntimeID: "rt-other", WorkspaceID: "ws-1"}, "runtime mismatch"},
		{Task{RuntimeID: "rt-1", WorkspaceID: "ws-other"}, "workspace mismatch"},
		{Task{RuntimeID: "rt-1", WorkspaceID: "ws-1"}, ""},
		{Task{RuntimeID: "rt-0", WorkspaceID: "ws-1"}, ""},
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

	_, err := c.claim(context.Background(), "rt-123")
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
	require.Equal(t, map[string]any{"error": "boom", "session_id": "sess-1"}, fx.failed["task-1"], "upstream classifies an empty failure_reason")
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
			name:    "declared oversize rejected before download",
			data:    hello,
			ref:     AttachmentRef{ID: "att-1", DownloadURL: downloadURL, SizeBytes: 10 << 20},
			wantErr: ErrAttachmentOversize,
		},
		{
			name:          "unknown size capped while reading",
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
			for _, auth := range fx.downloadAuth {
				require.Equal(t, "Bearer mat_task_token", auth)
			}
		})
	}
}

// Relative URLs are served by this API; an absolute URL must be https, or
// http to loopback.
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
		{"protocol-relative", "//evil.example/x", "insecure download URL"},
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

	beats := c.Heartbeat(context.Background())
	require.Equal(t, []RuntimeHeartbeat{{RuntimeID: "rt-123"}}, beats)

	fx.pendingModelListID = "req-9"
	beats = c.Heartbeat(context.Background())
	require.Equal(t, "req-9", beats[0].Ack.PendingModelList.ID)

	fx.runtimeGone = true
	beats = c.Heartbeat(context.Background())
	require.True(t, IsNotFound(beats[0].Err), "a deleted runtime must surface as 404, got %v", beats[0].Err)
	require.Equal(t, []string{"rt-123", "rt-123", "rt-123"}, fx.heartbeats)
}

// A stalled heartbeat times out on its own, so the runtimes after it still
// heartbeat within the interval.
func TestHeartbeatStalledRuntimeTimesOut(t *testing.T) {
	orig := heartbeatTimeout
	heartbeatTimeout = 50 * time.Millisecond
	t.Cleanup(func() { heartbeatTimeout = orig })
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a"}, RegisteredRuntime{ID: "rt-b", Profile: "b"})
	fx.stalledRuntimes = map[string]bool{"rt-a": true}

	start := time.Now()
	beats := c.Heartbeat(context.Background())
	require.Less(t, time.Since(start), 5*time.Second)
	require.Len(t, beats, 3)
	require.NoError(t, beats[0].Err)
	require.ErrorIs(t, beats[1].Err, context.DeadlineExceeded)
	require.NoError(t, beats[2].Err)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.ElementsMatch(t, []string{"rt-123", "rt-a", "rt-b"}, fx.heartbeats)
}

// Each runtime heartbeats on its own, so a deleted one does not hide the
// others' acks.
func TestHeartbeatPerRuntime(t *testing.T) {
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a"}, RegisteredRuntime{ID: "rt-b", Profile: "b"})
	fx.pendingModelListID = "req-1"
	fx.goneRuntimes = map[string]bool{"rt-a": true}

	beats := c.Heartbeat(context.Background())
	require.Len(t, beats, 3)
	require.ElementsMatch(t, []string{"rt-123", "rt-a", "rt-b"}, fx.heartbeats)
	require.NoError(t, beats[0].Err)
	require.Equal(t, "req-1", beats[0].Ack.PendingModelList.ID)
	require.Equal(t, "rt-a", beats[1].RuntimeID)
	require.True(t, IsNotFound(beats[1].Err))
	require.NoError(t, beats[2].Err)
	require.Equal(t, "req-1", beats[2].Ack.PendingModelList.ID)
}

// Three stalled runtimes cost one timeout, and results keep the runtimes' order.
func TestHeartbeatConcurrent(t *testing.T) {
	orig := heartbeatTimeout
	heartbeatTimeout = 300 * time.Millisecond
	t.Cleanup(func() { heartbeatTimeout = orig })
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a"}, RegisteredRuntime{ID: "rt-b", Profile: "b"})
	fx.stalledRuntimes = map[string]bool{"rt-123": true, "rt-a": true, "rt-b": true}

	start := time.Now()
	beats := c.Heartbeat(context.Background())
	require.Less(t, time.Since(start), 800*time.Millisecond)
	require.Len(t, beats, 3)
	for i, id := range []string{"rt-123", "rt-a", "rt-b"} {
		require.Equal(t, id, beats[i].RuntimeID)
		require.ErrorIs(t, beats[i].Err, context.DeadlineExceeded)
	}
}

func TestDeregister(t *testing.T) {
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a"})

	require.NoError(t, c.Deregister(context.Background()))
	require.Equal(t, []any{"rt-123", "rt-a"}, fx.deregistered)
}

func TestReportModelList(t *testing.T) {
	fx, c := newTestClient(t)
	ctx := context.Background()

	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-1",
		[]ModelEntry{{ID: "litellm/z-ai/glm-5.3-flash", Label: "GLM", Default: true}, {ID: "m2", Label: "M2"}}, ""))
	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-2", nil, ""))
	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-3", nil, "no agent"))
	require.NoError(t, c.ReportModelList(ctx, "rt-123", "req-4", []ModelEntry{{
		ID: "gpt-5", Label: "gpt-5",
		Thinking:     &ThinkingCatalog{SupportedLevels: []ThinkingLevel{{Value: "low", Label: "Low"}, {Value: "high", Label: "High"}}},
		ServiceTiers: []ServiceTier{{ID: "priority", Name: "Fast"}},
	}}, ""))

	require.Equal(t, []map[string]any{
		{"status": "completed", "supported": true, "models": []any{
			map[string]any{"id": "litellm/z-ai/glm-5.3-flash", "label": "GLM", "default": true},
			map[string]any{"id": "m2", "label": "M2"},
		}},
		{"status": "completed", "supported": true, "models": []any{}},
		{"status": "failed", "supported": false, "error": "no agent"},
		{"status": "completed", "supported": true, "models": []any{map[string]any{
			"id": "gpt-5", "label": "gpt-5",
			"thinking": map[string]any{"supported_levels": []any{
				map[string]any{"value": "low", "label": "Low"},
				map[string]any{"value": "high", "label": "High"},
			}},
			"service_tiers": []any{map[string]any{"id": "priority", "name": "Fast"}},
		}}},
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
	require.Equal(t, "/api/daemon/runtimes/rt-123/tasks/task-1/skill-bundles/resolve", fx.skillResolvePaths[0])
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

	c := New(testSettings(fixtureURL), &http.Client{Transport: &http.Transport{DialContext: ln.DialContext}}).(*api)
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

func TestResolveSkillBundleRejectedAfterStart(t *testing.T) {
	fx, c := newTestClient(t)
	fx.skillBundles["s1"] = map[string]any{"id": "s1", "source": "workspace", "name": "review"}
	task := Task{TaskID: "task-1", RuntimeID: "rt-123"}
	require.NoError(t, c.StartTask(context.Background(), &task))
	_, err := c.ResolveSkillBundle(context.Background(), task, SkillRef{ID: "s1"})
	require.True(t, IsConflict(err), "%v", err)
}

func TestClaimLoopPreparesBeforeStartAndExtendsLease(t *testing.T) {
	old := prepareLeaseRefresh
	prepareLeaseRefresh = 5 * time.Millisecond
	t.Cleanup(func() { prepareLeaseRefresh = old })
	setLoopTiming(t, time.Millisecond, time.Millisecond)
	fx, c := newTestClient(t)
	fx.skillBundles["s1"] = map[string]any{"id": "s1", "source": "workspace", "name": "review"}
	task := taskClaim("task-p")
	task["agent"] = map[string]any{"id": "agent-1", "skill_refs": []any{map[string]any{"id": "s1", "source": "workspace", "name": "review"}}}
	fx.claimQueue = []map[string]any{task}

	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan Skill, 1)
	handled := make(chan Task, 1)
	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, ClaimHooks{
			Prepare: func(ctx context.Context, task *Task) {
				time.Sleep(50 * time.Millisecond)
				skill, err := c.ResolveSkillBundle(ctx, *task, task.AgentSkillRefs[0])
				if err != nil {
					t.Error(err)
				}
				got <- skill
			},
			Handle: func(_ context.Context, task Task, release func()) { release(); handled <- task },
		})
	}()
	require.Equal(t, "s1", recv(t, got).ID)
	recv(t, handled)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.NotEmpty(t, fx.leaseExtensions)
	require.Equal(t, []string{"task-p"}, fx.started)
}

func TestClaimLoopTakesSlotBeforeClaiming(t *testing.T) {
	setLoopTiming(t, time.Millisecond, time.Millisecond)
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("task-1")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, ClaimHooks{
			Acquire: func(ctx context.Context) (func(), error) { <-ctx.Done(); return nil, ctx.Err() },
			Handle:  func(context.Context, Task, func()) { t.Error("handled without a slot") },
		})
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Zero(t, fx.claimRequests)
	require.Empty(t, fx.started)
}

// slotCounter is an Acquire hook counting taken and released slots.
type slotCounter struct{ taken, released atomic.Int32 }

func (s *slotCounter) acquire(context.Context) (func(), error) {
	s.taken.Add(1)
	var once sync.Once
	return func() { once.Do(func() { s.released.Add(1) }) }, nil
}

func (s *slotCounter) balanced() bool {
	n := s.taken.Load()
	return n > 0 && n == s.released.Load()
}

func TestClaimLoopReleasesEverySlot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*fixture)
		fatal bool
	}{
		{"empty poll", func(*fixture) {}, false},
		{"rejected claim", func(fx *fixture) {
			m := taskClaim("t")
			m["runtime_id"] = "rt-other"
			fx.claimQueue = []map[string]any{m}
		}, false},
		{"start 404", func(fx *fixture) {
			fx.claimQueue = []map[string]any{taskClaim("t")}
			fx.startStatusByTask["t"] = http.StatusNotFound
		}, false},
		{"start 409", func(fx *fixture) {
			fx.claimQueue = []map[string]any{taskClaim("t")}
			fx.startStatusByTask["t"] = http.StatusConflict
		}, false},
		{"start 500", func(fx *fixture) {
			fx.claimQueue = []map[string]any{taskClaim("t")}
			fx.startStatusByTask["t"] = http.StatusInternalServerError
		}, false},
		{"start 401", func(fx *fixture) {
			fx.claimQueue = []map[string]any{taskClaim("t")}
			fx.startStatusByTask["t"] = http.StatusUnauthorized
		}, true},
		{"handle returns", func(fx *fixture) { fx.claimQueue = []map[string]any{taskClaim("t")} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, c := newTestClient(t)
			tc.setup(fx)
			setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
			var slots slotCounter
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- c.ClaimLoop(ctx, ClaimHooks{
					Acquire: slots.acquire,
					Handle:  func(_ context.Context, _ Task, release func()) { release() },
				})
			}()
			if tc.fatal {
				require.True(t, IsAccessLost(recv(t, done)))
			} else {
				require.Eventually(t, func() bool { return slots.taken.Load() >= 2 }, 2*time.Second, time.Millisecond)
				cancel()
				require.ErrorIs(t, recv(t, done), context.Canceled)
			}
			// The loop has returned, so every in-flight task goroutine is done.
			require.Equal(t, slots.taken.Load(), slots.released.Load())
			require.True(t, slots.balanced())
		})
	}
}

func TestClaimLoopWaitsForInFlightHandlers(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("t")}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	entered, finish := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, ClaimHooks{Handle: func(_ context.Context, _ Task, release func()) {
			defer release()
			close(entered)
			<-finish
		}})
	}()
	recv(t, entered)
	cancel()
	select {
	case err := <-done:
		t.Fatalf("ClaimLoop returned %v with a handler in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(finish)
	require.ErrorIs(t, recv(t, done), context.Canceled)
}

// A cancel during Prepare must not start the task; the claim goes back to the
// server on a detached context and the slot is freed.
func TestClaimLoopHandsBackClaimCancelledDuringPrepare(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("t")}
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	var slots slotCounter
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	preparing := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, ClaimHooks{
			Acquire: slots.acquire,
			Prepare: func(pctx context.Context, _ *Task) { close(preparing); <-pctx.Done() },
			Handle:  func(context.Context, Task, func()) { t.Error("handled a cancelled claim") },
		})
	}()
	recv(t, preparing)
	cancel()
	require.ErrorIs(t, recv(t, done), context.Canceled)

	require.Equal(t, slots.taken.Load(), slots.released.Load())
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Empty(t, fx.started)
	require.Equal(t, "runtime_offline", fx.failed["t"]["failure_reason"])
}

// A shutdown that lands during /start (here failing it) hands the claim back
// on a detached context and frees the slot.
func TestClaimLoopHandsBackClaimWhenStartFailsDuringShutdown(t *testing.T) {
	fx, c := newTestClient(t)
	fx.claimQueue = []map[string]any{taskClaim("t")}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fx.onStart = cancel
	fx.startStatusByTask["t"] = http.StatusInternalServerError
	setLoopTiming(t, time.Millisecond, 5*time.Millisecond)
	var slots slotCounter
	done := make(chan error, 1)
	go func() {
		done <- c.ClaimLoop(ctx, ClaimHooks{
			Acquire: slots.acquire,
			Handle:  func(context.Context, Task, func()) { t.Error("handled a cancelled claim") },
		})
	}()
	require.ErrorIs(t, recv(t, done), context.Canceled)

	require.True(t, slots.balanced())
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, "runtime_offline", fx.failed["t"]["failure_reason"])
}

// A claim whose start landed but whose run context is already done is failed
// for requeue, never run.
func TestRunTaskHandsBackStartedClaimOnShutdown(t *testing.T) {
	fx, c := newTestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var slots slotCounter
	release, err := slots.acquire(ctx)
	require.NoError(t, err)

	task := Task{TaskID: "t", AuthToken: "mat_x"}
	require.NoError(t, c.runTask(ctx, context.Background(), task, ClaimHooks{
		Handle: func(context.Context, Task, func()) { t.Error("ran a cancelled claim") },
	}, release))

	require.True(t, slots.balanced())
	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, []string{"t"}, fx.started)
	require.Equal(t, "runtime_offline", fx.failed["t"]["failure_reason"])
}
