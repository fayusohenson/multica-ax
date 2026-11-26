package multicaclient

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func (f *fixture) handleWake(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.wakeHeaders = append(f.wakeHeaders, r.Header.Clone())
	f.wakeQueries = append(f.wakeQueries, r.URL.RawQuery)
	status := f.wakeStatus
	f.mu.Unlock()
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	f.wakeConns <- conn
}

// setWakeTiming shrinks the reconnect backoff and stretches both poll
// intervals so only a wake hint can trigger a prompt claim.
func setWakeTiming(t *testing.T) {
	t.Helper()
	setLoopTiming(t, time.Millisecond, time.Hour)
	oldPoll, oldBackoff, oldMax := wakePollInterval, wakeBackoff, wakeMaxBackoff
	wakePollInterval, wakeBackoff, wakeMaxBackoff = time.Hour, time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { wakePollInterval, wakeBackoff, wakeMaxBackoff = oldPoll, oldBackoff, oldMax })
}

// startWakeLoop runs WakeLoop against the fixture and returns its cancel
// func and result.
func startWakeLoop(t *testing.T, fx *fixture, c *client, hooks WakeHooks) (context.CancelFunc, <-chan error) {
	t.Helper()
	c.wsDialer.NetDialContext = fx.ln.DialContext
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		res <- c.WakeLoop(ctx, hooks)
	}()
	t.Cleanup(func() {
		cancel()
		<-exited
	})
	return cancel, res
}

func sendFrame(t *testing.T, conn *websocket.Conn, typ string, payload map[string]any) {
	t.Helper()
	require.NoError(t, conn.WriteJSON(map[string]any{"type": typ, "payload": payload}))
}

func TestWakeLoopDispatchesHints(t *testing.T) {
	setWakeTiming(t)
	fx, c := newTestClient(t)
	supplements := make(chan string, 4)
	gone := make(chan string, 4)
	startWakeLoop(t, fx, c, WakeHooks{
		SupplementAvailable: func(id string) { supplements <- id },
		RuntimeGone:         func(id string) { gone <- id },
	})
	conn := recv(t, (<-chan *websocket.Conn)(fx.wakeConns))
	defer func() { _ = conn.Close() }()
	require.Eventually(t, c.wakeUp.Load, 2*time.Second, 5*time.Millisecond)

	fx.mu.Lock()
	h, query := fx.wakeHeaders[0], fx.wakeQueries[0]
	fx.mu.Unlock()
	require.Equal(t, "Bearer pat-token", h.Get("Authorization"))
	require.Equal(t, "ws-1", h.Get("X-Workspace-ID"))
	require.Equal(t, clientCapabilities, h.Get("X-Client-Capabilities"))
	require.Equal(t, "runtime_ids=rt-123", query)

	// The first poll is immediate; the next would wait an hour.
	handled, _ := startClaimLoop(t, c, nil)
	fx.eventually(t, func() bool { return fx.claimRequests == 1 }, "initial poll")
	fx.mu.Lock()
	fx.claimQueue = append(fx.claimQueue, taskClaim("task-1"))
	fx.mu.Unlock()

	sendFrame(t, conn, "daemon:task_available", map[string]any{"runtime_id": "rt-123", "task_id": "task-1"})
	require.Equal(t, "task-1", recv(t, handled).TaskID)

	sendFrame(t, conn, "daemon:task_supplement_available", map[string]any{"runtime_id": "rt-123", "task_id": "task-9"})
	require.Equal(t, "task-9", recv(t, (<-chan string)(supplements)))

	sendFrame(t, conn, "daemon:heartbeat_ack", map[string]any{"runtime_id": "rt-123", "status": "ok", "runtime_gone": false})
	sendFrame(t, conn, "daemon:heartbeat_ack", map[string]any{"runtime_id": "rt-123", "status": "ok", "runtime_gone": true})
	require.Equal(t, "rt-123", recv(t, (<-chan string)(gone)))
	require.Empty(t, gone, "an ack without runtime_gone must not fire the hook")
}

func TestWakeLoopReconnects(t *testing.T) {
	setWakeTiming(t)
	fx, c := newTestClient(t)
	cancel, res := startWakeLoop(t, fx, c, WakeHooks{})

	first := recv(t, (<-chan *websocket.Conn)(fx.wakeConns))
	require.NoError(t, first.Close())
	second := recv(t, (<-chan *websocket.Conn)(fx.wakeConns))
	defer func() { _ = second.Close() }()
	require.Eventually(t, c.wakeUp.Load, 2*time.Second, 5*time.Millisecond)

	cancel()
	require.ErrorIs(t, recv(t, res), context.Canceled)
	require.False(t, c.wakeUp.Load())
}

func TestWakeSocketSubscribesEveryRuntime(t *testing.T) {
	setWakeTiming(t)
	fx, c := newTestClient(t)
	c.runtimes = append(c.runtimes, RegisteredRuntime{ID: "rt-a", Profile: "a"}, RegisteredRuntime{ID: "rt-b", Profile: "b"})
	startWakeLoop(t, fx, c, WakeHooks{})
	conn := recv(t, (<-chan *websocket.Conn)(fx.wakeConns))
	defer func() { _ = conn.Close() }()

	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, "runtime_ids="+url.QueryEscape("rt-123,rt-a,rt-b"), fx.wakeQueries[0])
}

func TestWakeLoopRequiresRegistration(t *testing.T) {
	_, c := newTestClient(t)
	c.runtimes = nil
	require.Error(t, c.WakeLoop(context.Background(), WakeHooks{}))
}

func TestWakeSocketRejectedHandshakeOmitsURL(t *testing.T) {
	fx, c := newTestClient(t)
	c.token = "secret-token"
	c.base = "http://127.0.0.1:1/missing"
	c.wsDialer.NetDialContext = fx.ln.DialContext
	_, err := c.dialWake(context.Background())
	require.Equal(t, http.StatusNotFound, apiStatus(err))
	require.NotContains(t, err.Error(), "secret-token")
	require.NotContains(t, err.Error(), "127.0.0.1")
}

// logRecorder keeps every record logged through it.
type logRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (l *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logRecorder) WithGroup(string) slog.Handler            { return l }

func (l *logRecorder) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r)
	return nil
}

func (l *logRecorder) count(level slog.Level) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.records {
		if r.Level == level {
			n++
		}
	}
	return n
}

// A socket that never connects warns once per outage, then retries quietly.
func TestWakeLoopWarnsOncePerOutage(t *testing.T) {
	setWakeTiming(t)
	logs := &logRecorder{}
	old := slog.Default()
	slog.SetDefault(slog.New(logs))
	t.Cleanup(func() { slog.SetDefault(old) })
	fx, c := newTestClient(t)
	c.base = "ftp://multica.example"
	startWakeLoop(t, fx, c, WakeHooks{})

	require.Eventually(t, func() bool { return logs.count(slog.LevelDebug) >= 2 }, 2*time.Second, time.Millisecond)
	logs.mu.Lock()
	defer logs.mu.Unlock()
	var warnings []string
	for _, r := range logs.records {
		if r.Level == slog.LevelWarn {
			warnings = append(warnings, r.Message)
		}
	}
	require.Equal(t, []string{"multica wake socket unavailable; claims fall back to polling"}, warnings)
}

// A refused credential ends the loop, as it ends ClaimLoop.
func TestWakeLoopReturnsOnLostAccess(t *testing.T) {
	setWakeTiming(t)
	fx, c := newTestClient(t)
	fx.wakeStatus = http.StatusUnauthorized
	_, res := startWakeLoop(t, fx, c, WakeHooks{})

	err := recv(t, res)
	require.Equal(t, http.StatusUnauthorized, apiStatus(err))
}

// A server without the endpoint is noted once and retried at the maximum
// backoff, in case an upgrade adds it; claims keep polling.
func TestWakeLoopRetriesWhenUnsupported(t *testing.T) {
	setWakeTiming(t)
	logs := &logRecorder{}
	old := slog.Default()
	slog.SetDefault(slog.New(logs))
	t.Cleanup(func() { slog.SetDefault(old) })
	fx, c := newTestClient(t)
	fx.wakeStatus = http.StatusNotFound
	_, res := startWakeLoop(t, fx, c, WakeHooks{})

	require.Eventually(t, func() bool {
		fx.mu.Lock()
		defer fx.mu.Unlock()
		return len(fx.wakeHeaders) >= 3
	}, 2*time.Second, time.Millisecond, "the handshake is retried")
	require.Empty(t, res, "the loop keeps running")
	require.Equal(t, 1, logs.count(slog.LevelInfo))
	require.Zero(t, logs.count(slog.LevelWarn))
}
