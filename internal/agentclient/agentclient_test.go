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
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

const password = "pw"

// scripted is a harness whose turns run fn.
type scripted struct {
	mu    sync.Mutex
	turns []agentserver.Turn
	fn    func(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error)
}

var testConfig = agentapi.RunConfig{Endpoint: &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointAnthropic, BaseURL: "https://gw.example", AuthHeader: "x-api-key", Model: "m"}}

func (s *scripted) Check(agentapi.RunConfig) error { return nil }

func (s *scripted) Run(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error) {
	s.mu.Lock()
	s.turns = append(s.turns, t)
	s.mu.Unlock()
	return s.fn(ctx, t, emit)
}

func newClient(t *testing.T, h agentserver.Harness, root string) *Client {
	t.Helper()
	return newClientIn(t, h, root, "/workspace")
}

func newClientIn(t *testing.T, h agentserver.Harness, root, workdir string) *Client {
	t.Helper()
	srv, err := agentserver.New(h, agentserver.Config{Root: root, Workdir: workdir, Password: password}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("bridge", password) })
	return New(hc)
}

func collect(t *testing.T, events <-chan agentapi.Event) []agentapi.Event {
	t.Helper()
	var out []agentapi.Event
	timeout := time.After(5 * time.Second)
	for {
		select {
		case e, ok := <-events:
			require.True(t, ok, "stream closed before the turn ended")
			out = append(out, e)
			if e.Kind == agentapi.EventTurnEnd || e.Kind == agentapi.EventError {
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
	p := newClient(t, h, t.TempDir())

	sess, err := p.Start(ctx, agentapi.CreateSessionRequest{Agent: "build"})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	baseline, err := sess.LatestEventID(ctx)
	require.NoError(t, err)
	require.Empty(t, baseline)

	events, err := sess.Events(ctx, baseline)
	require.NoError(t, err)
	require.NoError(t, sess.SendPrompt(ctx, "p1", "one"))
	got := collect(t, events)

	require.Len(t, got, 4)
	require.Equal(t, []string{"1", "2", "3", "4"}, []string{got[0].ID, got[1].ID, got[2].ID, got[3].ID})
	require.Equal(t, agentapi.EventToolCall, got[0].Kind)
	require.Equal(t, "Bash", got[0].Tool)
	require.JSONEq(t, `{"command":"ls"}`, string(got[0].Input))
	require.Equal(t, agentapi.EventToolResult, got[1].Kind)
	require.Equal(t, "done: one", got[2].Text)
	require.Equal(t, agentapi.EventTurnEnd, got[3].Kind, "the server adds the terminal event")

	require.NoError(t, sess.WaitIdle(ctx))
	info, err := sess.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, &agentapi.Turn{PromptID: "p1", End: &got[3]}, info.Turn)
	require.NoError(t, sess.SendPrompt(ctx, "p1", "one"), "a resent prompt is a no-op")

	// The second turn resumes the harness state and the stream resumes after
	// the cursor.
	latest, err := sess.LatestEventID(ctx)
	require.NoError(t, err)
	require.Equal(t, "4", latest)
	events, err = sess.Events(ctx, latest)
	require.NoError(t, err)
	require.NoError(t, sess.SendPrompt(ctx, "p2", "two"))
	got = collect(t, events)
	require.Equal(t, "5", got[0].ID)

	require.Len(t, h.turns, 2)
	require.Empty(t, h.turns[0].State)
	require.Equal(t, "claude-session-one", h.turns[1].State)
	require.Equal(t, testConfig, h.turns[1].Config)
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
	sess, err := newClient(t, h, t.TempDir()).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	err = sess.SendPrompt(ctx, "p-long", "long")
	require.NoError(t, err)
	<-started

	err = sess.SendPrompt(ctx, "p-second", "second")
	require.ErrorContains(t, err, "409")

	require.NoError(t, sess.Abort(ctx))
	got := collect(t, events)
	require.Equal(t, agentapi.EventError, got[len(got)-1].Kind)
	require.True(t, got[len(got)-1].Cancelled)
	require.NoError(t, sess.WaitIdle(ctx))
	require.NoError(t, sess.Abort(ctx), "aborting an idle session is not an error")
}

func TestHarnessErrorEndsTurn(t *testing.T) {
	ctx := context.Background()
	h := &scripted{fn: func(context.Context, agentserver.Turn, func(agentapi.Event)) (string, error) {
		return "", context.DeadlineExceeded
	}}
	sess, err := newClient(t, h, t.TempDir()).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	err = sess.SendPrompt(ctx, "p-x", "x")
	require.NoError(t, err)
	got := collect(t, events)
	require.Len(t, got, 1)
	require.Equal(t, agentapi.EventError, got[0].Kind)
	require.False(t, got[0].Cancelled)
	require.Contains(t, got[0].Text, "deadline exceeded")
}

func TestTerminalEventCarriesUsage(t *testing.T) {
	ctx := context.Background()
	usage := []agentapi.Usage{
		{Model: "claude-opus-4-1", InputTokens: 12, OutputTokens: 340, CacheReadTokens: 5600, CacheWriteTokens: 780},
		{Model: "claude-haiku-4-5", InputTokens: 900, OutputTokens: 30},
	}
	h := &scripted{fn: func(_ context.Context, _ agentserver.Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventTurnEnd, Usage: usage})
		return "", nil
	}}
	sess, err := newClient(t, h, t.TempDir()).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	err = sess.SendPrompt(ctx, "p-x", "x")
	require.NoError(t, err)
	got := collect(t, events)
	require.Len(t, got, 1)
	require.Equal(t, agentapi.EventTurnEnd, got[0].Kind)
	require.Equal(t, usage, got[0].Usage)
}

func TestMissingSession(t *testing.T) {
	ctx := context.Background()
	p := newClient(t, &scripted{}, t.TempDir())
	_, err := p.Attach(ctx, "ses_missing")
	require.ErrorIs(t, err, ErrSessionGone)
}

func TestEventsCursorAhead(t *testing.T) {
	ctx := context.Background()
	sess, err := newClient(t, &scripted{}, t.TempDir()).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	_, err = sess.Events(ctx, "5")
	require.ErrorIs(t, err, ErrCursorAhead)
}

func TestAttachSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	h := &scripted{fn: func(_ context.Context, _ agentserver.Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: "hi"})
		return "state-1", nil
	}}
	sess, err := newClient(t, h, root).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	err = sess.SendPrompt(ctx, "p-x", "x")
	require.NoError(t, err)
	collect(t, events)
	require.NoError(t, sess.WaitIdle(ctx))

	restarted := &scripted{fn: h.fn}
	again, err := newClient(t, restarted, root).Attach(ctx, sess.SessionID())
	require.NoError(t, err)
	latest, err := again.LatestEventID(ctx)
	require.NoError(t, err)
	require.Equal(t, "2", latest)
	events, err = again.Events(ctx, latest)
	require.NoError(t, err)
	err = again.SendPrompt(ctx, "p-y", "y")
	require.NoError(t, err)
	collect(t, events)
	require.Equal(t, "state-1", restarted.turns[0].State)
}

func TestFiles(t *testing.T) {
	ctx := context.Background()
	workdir := t.TempDir()
	sess, err := newClientIn(t, &scripted{}, t.TempDir(), workdir).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	require.Equal(t, workdir, sess.Workdir())

	_, err = sess.FileContent(ctx, "missing.txt")
	require.ErrorIs(t, err, ErrFileUnavailable)

	require.NoError(t, sess.WriteFile(ctx, ".claude/skills/a b/SKILL.md", []byte("skill")))
	data, err := sess.FileContent(ctx, ".claude/skills/a b/SKILL.md")
	require.NoError(t, err)
	require.Equal(t, "skill", string(data))

	require.Error(t, sess.WriteFile(ctx, "../escape", []byte("x")))
	require.NoFileExists(t, filepath.Join(filepath.Dir(workdir), "escape"))
}

func TestSkillsAndWorkspace(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	h := &scripted{fn: func(context.Context, agentserver.Turn, func(agentapi.Event)) (string, error) { return "", nil }}
	sess, err := newClientIn(t, h, root, t.TempDir()).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))

	require.NoError(t, sess.WriteSkillFile(ctx, "a b", "refs/x y.md", []byte("x")))
	require.FileExists(t, filepath.Join(root, sess.SessionID(), "skills", "a b", "refs", "x y.md"))
	require.NoError(t, sess.ClearSkills(ctx))
	require.NoDirExists(t, filepath.Join(root, sess.SessionID(), "skills", "a b"))

	require.NoError(t, sess.PrepareWorkspace(ctx, []agentapi.Repo{{URL: "git@example.com:a/b.git"}}))
	require.NoError(t, sess.WaitIdle(ctx))
	info, err := sess.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, agentapi.WorkspaceReady, info.Workspace.State)
	require.Len(t, info.Workspace.Notices, 1)
}

// The idempotent workspace and wait requests ride out a route that briefly
// cannot reach the agent server.
func TestTransientRetry(t *testing.T) {
	prev := transientBackoff
	transientBackoff = time.Millisecond
	t.Cleanup(func() { transientBackoff = prev })
	calls := map[string]int{}
	var mu sync.Mutex
	hc := pipenet.Serve(t.Cleanup, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls[r.URL.Path]++
		n := calls[r.URL.Path]
		mu.Unlock()
		if n == 1 {
			http.Error(w, "upstream connect error", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}), nil)
	sess := New(hc).session(agentapi.Session{ID: "s"})
	require.NoError(t, sess.PrepareWorkspace(context.Background(), nil))
	require.NoError(t, sess.WaitIdle(context.Background()))
	require.Equal(t, map[string]int{"/v1/sessions/s/workspace": 2, "/v1/sessions/s/wait": 2}, calls)
}

func TestClosedSession(t *testing.T) {
	ctx := context.Background()
	sess, err := newClient(t, &scripted{}, t.TempDir()).Start(ctx, agentapi.CreateSessionRequest{})
	require.NoError(t, err)
	require.NoError(t, sess.Configure(ctx, testConfig))
	events, err := sess.Events(ctx, "")
	require.NoError(t, err)
	require.NoError(t, sess.Close(ctx))
	for range events {
	}
	err = sess.SendPrompt(ctx, "p-x", "x")
	require.ErrorIs(t, err, ErrSessionClosed)
}

func TestEventsMissingSession(t *testing.T) {
	p := newClient(t, &scripted{}, t.TempDir())
	_, err := p.session(agentapi.Session{ID: "ses_missing"}).Events(context.Background(), "")
	require.ErrorIs(t, err, ErrSessionGone)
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
	events, err := New(hc).session(agentapi.Session{ID: "s"}).Events(context.Background(), "")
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
	_, err := New(hc).session(agentapi.Session{ID: "s"}).Events(context.Background(), "")
	require.ErrorIs(t, err, ErrAgentUnreachable)
}
