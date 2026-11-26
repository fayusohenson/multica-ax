package agentclient

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
	"github.com/fayusohenson/multica-ax/internal/provider"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

const password = "pw"

// scripted is a harness whose turns run fn.
type scripted struct {
	mu    sync.Mutex
	turns []agentserver.Turn
	fn    func(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error)
}

func (s *scripted) Configure(context.Context, string, agentapi.RunConfig) error { return nil }

func (s *scripted) Run(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error) {
	s.mu.Lock()
	s.turns = append(s.turns, t)
	s.mu.Unlock()
	return s.fn(ctx, t, emit)
}

func newProvider(t *testing.T, h agentserver.Harness, root string) provider.Provider {
	t.Helper()
	srv, err := agentserver.New(h, root, password, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("bridge", password) })
	return New("claude-code", hc)
}

func collect(t *testing.T, events <-chan provider.Event) []provider.Event {
	t.Helper()
	var out []provider.Event
	timeout := time.After(5 * time.Second)
	for {
		select {
		case e, ok := <-events:
			require.True(t, ok, "stream closed before the turn ended")
			out = append(out, e)
			if e.Kind == provider.EventTurnEnd || e.Kind == provider.EventError {
				return out
			}
		case <-timeout:
			t.Fatal("timed out waiting for the turn to end")
		}
	}
}

func TestTurnLifecycle(t *testing.T) {
	ctx := context.Background()
	h := &scripted{fn: func(_ context.Context, turn agentserver.Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventToolCall, Tool: "Bash", CallID: "c1", Input: json.RawMessage(`{"command":"ls"}`)})
		emit(agentapi.Event{Kind: agentapi.EventToolResult, CallID: "c1", Text: "README.md"})
		emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: "done: " + turn.Prompt})
		return "claude-session-" + turn.Prompt, nil
	}}
	p := newProvider(t, h, t.TempDir())

	sess, err := p.Start(ctx, provider.SessionOpts{Model: "claude-sonnet-4-5", Agents: []string{"build"}, Workdir: "/workspace"})
	require.NoError(t, err)
	baseline, err := sess.LatestEventID(ctx)
	require.NoError(t, err)
	require.Empty(t, baseline)

	events, err := sess.Events(ctx, baseline)
	require.NoError(t, err)
	msgID, err := sess.SendPrompt(ctx, "one")
	require.NoError(t, err)
	got := collect(t, events)

	require.Len(t, got, 4)
	require.Equal(t, []string{"1", "2", "3", "4"}, []string{got[0].ID, got[1].ID, got[2].ID, got[3].ID})
	require.Equal(t, provider.EventToolCall, got[0].Kind)
	require.Equal(t, "Bash", got[0].Tool)
	require.Equal(t, map[string]any{"command": "ls"}, got[0].Input)
	require.Equal(t, provider.EventToolResult, got[1].Kind)
	require.Equal(t, "done: one", got[2].Text)
	require.Equal(t, provider.EventTurnEnd, got[3].Kind, "the server adds the terminal event")

	require.NoError(t, sess.WaitIdle(ctx))
	history, err := sess.History(ctx)
	require.NoError(t, err)
	require.Len(t, history, 2)
	require.Equal(t, msgID, history[0].ID)
	require.Equal(t, "user", history[0].Role)
	require.Equal(t, "done: one", history[1].Text)

	// The second turn resumes the harness state and the stream resumes after
	// the cursor.
	latest, err := sess.LatestEventID(ctx)
	require.NoError(t, err)
	require.Equal(t, "4", latest)
	events, err = sess.Events(ctx, latest)
	require.NoError(t, err)
	_, err = sess.SendPrompt(ctx, "two")
	require.NoError(t, err)
	got = collect(t, events)
	require.Equal(t, "5", got[0].ID)

	require.Len(t, h.turns, 2)
	require.Empty(t, h.turns[0].State)
	require.Equal(t, "claude-session-one", h.turns[1].State)
	require.Equal(t, "claude-sonnet-4-5", h.turns[1].Model)
	require.Equal(t, "build", h.turns[1].Agent)
	require.Equal(t, "/workspace", h.turns[1].Workdir)
}

func TestAbortAndBusy(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	h := &scripted{fn: func(ctx context.Context, _ agentserver.Turn, _ func(agentapi.Event)) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}}
	sess, err := newProvider(t, h, t.TempDir()).Start(ctx, provider.SessionOpts{Workdir: "/w"})
	require.NoError(t, err)
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	_, err = sess.SendPrompt(ctx, "long")
	require.NoError(t, err)
	<-started

	_, err = sess.SendPrompt(ctx, "second")
	require.ErrorContains(t, err, "409")

	require.NoError(t, sess.Abort(ctx))
	got := collect(t, events)
	require.Equal(t, provider.EventError, got[len(got)-1].Kind)
	require.True(t, got[len(got)-1].Cancelled)
	require.NoError(t, sess.WaitIdle(ctx))
	require.NoError(t, sess.Abort(ctx), "aborting an idle session is not an error")
}

func TestHarnessErrorEndsTurn(t *testing.T) {
	ctx := context.Background()
	h := &scripted{fn: func(context.Context, agentserver.Turn, func(agentapi.Event)) (string, error) {
		return "", context.DeadlineExceeded
	}}
	sess, err := newProvider(t, h, t.TempDir()).Start(ctx, provider.SessionOpts{Workdir: "/w"})
	require.NoError(t, err)
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	_, err = sess.SendPrompt(ctx, "x")
	require.NoError(t, err)
	got := collect(t, events)
	require.Len(t, got, 1)
	require.Equal(t, provider.EventError, got[0].Kind)
	require.False(t, got[0].Cancelled)
	require.Contains(t, got[0].Text, "deadline exceeded")
}

func TestTerminalEventCarriesUsage(t *testing.T) {
	ctx := context.Background()
	usage := []agentapi.Usage{
		{Model: "claude-opus-4-1", InputTokens: 12, OutputTokens: 340, CacheReadTokens: 5600, CacheWriteTokens: 780, CostUSDTicks: 412_345_000},
		{Model: "claude-haiku-4-5", InputTokens: 900, OutputTokens: 30},
	}
	h := &scripted{fn: func(_ context.Context, _ agentserver.Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventTurnEnd, Usage: usage})
		return "", nil
	}}
	sess, err := newProvider(t, h, t.TempDir()).Start(ctx, provider.SessionOpts{Workdir: "/w"})
	require.NoError(t, err)
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	_, err = sess.SendPrompt(ctx, "x")
	require.NoError(t, err)
	got := collect(t, events)
	require.Len(t, got, 1)
	require.Equal(t, provider.EventTurnEnd, got[0].Kind)
	require.Equal(t, usage, got[0].Usage)
}

func TestMissingSession(t *testing.T) {
	ctx := context.Background()
	p := newProvider(t, &scripted{}, t.TempDir())
	_, err := p.Attach(ctx, "ses_missing")
	require.ErrorIs(t, err, provider.ErrSessionGone)
}

func TestEventsCursorAhead(t *testing.T) {
	ctx := context.Background()
	sess, err := newProvider(t, &scripted{}, t.TempDir()).Start(ctx, provider.SessionOpts{Workdir: "/w"})
	require.NoError(t, err)
	_, err = sess.Events(ctx, "5")
	require.ErrorIs(t, err, provider.ErrCursorAhead)
}

func TestAttachSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	h := &scripted{fn: func(_ context.Context, _ agentserver.Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: "hi"})
		return "state-1", nil
	}}
	sess, err := newProvider(t, h, root).Start(ctx, provider.SessionOpts{Workdir: "/w"})
	require.NoError(t, err)
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	_, err = sess.SendPrompt(ctx, "x")
	require.NoError(t, err)
	collect(t, events)
	require.NoError(t, sess.WaitIdle(ctx))

	restarted := &scripted{fn: h.fn}
	again, err := newProvider(t, restarted, root).Attach(ctx, sess.SessionID())
	require.NoError(t, err)
	latest, err := again.LatestEventID(ctx)
	require.NoError(t, err)
	require.Equal(t, "2", latest)
	events, err = again.Events(ctx, latest)
	require.NoError(t, err)
	_, err = again.SendPrompt(ctx, "y")
	require.NoError(t, err)
	collect(t, events)
	require.Equal(t, "state-1", restarted.turns[0].State)
}

func TestFiles(t *testing.T) {
	ctx := context.Background()
	workdir := t.TempDir()
	sess, err := newProvider(t, &scripted{}, t.TempDir()).Start(ctx, provider.SessionOpts{Workdir: workdir})
	require.NoError(t, err)

	_, err = sess.FileContent(ctx, "missing.txt")
	require.ErrorIs(t, err, provider.ErrFileUnavailable)

	require.NoError(t, sess.WriteFile(ctx, ".claude/skills/a b/SKILL.md", []byte("skill")))
	data, err := sess.FileContent(ctx, ".claude/skills/a b/SKILL.md")
	require.NoError(t, err)
	require.Equal(t, "skill", string(data))

	require.Error(t, sess.WriteFile(ctx, "../escape", []byte("x")))
	require.NoFileExists(t, filepath.Join(filepath.Dir(workdir), "escape"))
}

func TestClosedSession(t *testing.T) {
	ctx := context.Background()
	sess, err := newProvider(t, &scripted{}, t.TempDir()).Start(ctx, provider.SessionOpts{Workdir: "/w"})
	require.NoError(t, err)
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	require.NoError(t, sess.Close(ctx))
	for range events {
	}
	_, err = sess.SendPrompt(ctx, "x")
	require.ErrorIs(t, err, provider.ErrSessionClosed)
}

func TestEventsMissingSession(t *testing.T) {
	p := newProvider(t, &scripted{}, t.TempDir()).(*client)
	_, err := p.session(agentapi.Session{ID: "ses_missing"}).Events(context.Background(), "")
	require.ErrorIs(t, err, provider.ErrSessionGone)
}

// A stream that goes silent, without even a keepalive, is closed so the
// caller re-dials instead of waiting on a dead tunnel.
func TestEventsIdleStreamCloses(t *testing.T) {
	prev := streamIdleTimeout
	streamIdleTimeout = 50 * time.Millisecond
	t.Cleanup(func() { streamIdleTimeout = prev })
	hc := pipenet.Serve(t.Cleanup, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}), nil)
	events, err := New("x", hc).(*client).session(agentapi.Session{ID: "s"}).Events(context.Background(), "")
	require.NoError(t, err)
	select {
	case _, ok := <-events:
		require.False(t, ok)
	case <-time.After(5 * time.Second):
		t.Fatal("a silent stream must close")
	}
}

func TestEventsRouterCannotReachAgentServer(t *testing.T) {
	hc := pipenet.Serve(t.Cleanup, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "upstream connect error", http.StatusServiceUnavailable)
	}), nil)
	_, err := New("x", hc).(*client).session(agentapi.Session{ID: "s"}).Events(context.Background(), "")
	require.ErrorIs(t, err, provider.ErrAgentUnreachable)
}
