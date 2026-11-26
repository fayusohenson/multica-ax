package agentserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

type blockingHarness struct{ started chan struct{} }

func (blockingHarness) Configure(context.Context, string, agentapi.RunConfig) error { return nil }

func (h blockingHarness) Run(ctx context.Context, _ Turn, _ func(agentapi.Event)) (string, error) {
	close(h.started)
	<-ctx.Done()
	return "", ctx.Err()
}

func serve(t *testing.T, h Harness, root, password string) *http.Client {
	t.Helper()
	srv, err := New(h, root, "secret", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	return pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", password) })
}

func request(t *testing.T, hc *http.Client, method, path, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, path, strings.NewReader(body))
	require.NoError(t, err)
	resp, err := hc.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func newSession(t *testing.T, hc *http.Client, workdir string) string {
	t.Helper()
	resp := request(t, hc, http.MethodPost, "/v1/sessions", `{"workdir":"`+workdir+`"}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var s agentapi.Session
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&s))
	return s.ID
}

func TestNewRequiresPassword(t *testing.T) {
	_, err := New(blockingHarness{}, t.TempDir(), "", slog.New(slog.DiscardHandler))
	require.Error(t, err)
}

func TestAuth(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "wrong")
	require.Equal(t, http.StatusUnauthorized, request(t, hc, http.MethodPost, "/v1/sessions", `{"workdir":"/w"}`).StatusCode)
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodGet, "/healthz", "").StatusCode)
}

func TestCreateSessionValidation(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	require.Equal(t, http.StatusBadRequest, request(t, hc, http.MethodPost, "/v1/sessions", `{"workdir":"relative"}`).StatusCode)
	require.Equal(t, http.StatusBadRequest, request(t, hc, http.MethodPost, "/v1/sessions", `not json`).StatusCode)
}

func TestConfigureValidation(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	path := "/v1/sessions/" + newSession(t, hc, "/w") + "/config"
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, path, `{"thinking_level":"high","service_tier":"priority"}`).StatusCode)
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, path, `{"thinking_level":"high --x"}`).StatusCode)
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, path, `{"service_tier":"a\"b"}`).StatusCode)
}

func TestFilePathsStayInWorkdir(t *testing.T) {
	workdir := filepath.Join(t.TempDir(), "w")
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	id := newSession(t, hc, workdir)
	for _, path := range []string{"%2E%2E/escape", "..%2Fescape", "%2Fetc%2Fpasswd"} {
		resp := request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/files/"+path, "x")
		require.GreaterOrEqual(t, resp.StatusCode, 400, path)
	}
	require.NoFileExists(t, filepath.Join(filepath.Dir(workdir), "escape"))
}

// A turn interrupted by a server restart is closed with an error event and
// the session accepts prompts again.
func TestRestartClosesInterruptedTurn(t *testing.T) {
	root := t.TempDir()
	h := blockingHarness{started: make(chan struct{})}
	hc := serve(t, h, root, "secret")
	id := newSession(t, hc, "/w")
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"text":"x"}`).StatusCode)
	<-h.started

	// Simulate a crash: the persisted meta still says busy.
	data, err := os.ReadFile(filepath.Join(root, id, "session.json"))
	require.NoError(t, err)
	require.Contains(t, string(data), `"busy":true`)
	snapshot := t.TempDir()
	require.NoError(t, os.CopyFS(snapshot, os.DirFS(root)))

	sessions, err := loadSessions(snapshot, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	s := sessions[id]
	require.False(t, s.meta.Busy)
	require.Len(t, s.events, 1)
	require.Equal(t, agentapi.EventError, s.events[0].Kind)
	require.Equal(t, "1", s.events[0].ID)
}

// A crash between the turn's terminal event and the busy=false save must not
// add a second terminal event on restart.
func TestRestartKeepsOneTerminalEvent(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "ses_x")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "session.json"), []byte(`{"id":"ses_x","workdir":"/w","busy":true,"turn_start":1}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "events.jsonl"),
		[]byte(`{"id":"1","kind":"turn_end"}`+"\n"+`{"id":"2","kind":"message_part","text":"hi"}`+"\n"+`{"id":"3","kind":"turn_end"}`+"\n"), 0o600))
	sessions, err := loadSessions(root, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.Len(t, sessions["ses_x"].events, 3, "the previous turn's terminal event does not count for the interrupted one")
	require.False(t, sessions["ses_x"].meta.Busy)
}

// Shutting down under a running turn fails it; only a bridge abort cancels.
func TestShutdownFailsRunningTurnAndRefusesNewOnes(t *testing.T) {
	h := blockingHarness{started: make(chan struct{})}
	srv, err := New(h, t.TempDir(), "secret", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc, "/w")
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"text":"x"}`).StatusCode)
	<-h.started

	srv.Shutdown()
	require.Equal(t, http.StatusServiceUnavailable, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"text":"y"}`).StatusCode)
	sess := srv.sessions[id]
	sess.mu.Lock()
	defer sess.mu.Unlock()
	require.False(t, sess.meta.Busy)
	require.Len(t, sess.events, 1)
	require.Equal(t, agentapi.EventError, sess.events[0].Kind)
	require.False(t, sess.events[0].Cancelled, "a shutdown is not an abort")
}

func TestTornEventLogLineIsDropped(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "ses_x")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "session.json"), []byte(`{"id":"ses_x","workdir":"/w"}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "events.jsonl"),
		[]byte(`{"id":"1","kind":"turn_end"}`+"\n"+`{"id":"2","ki`), 0o600))
	sessions, err := loadSessions(root, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.Len(t, sessions["ses_x"].events, 1)
}

// A crash between creating a session directory and writing session.json
// must not stop the server from starting.
func TestSessionWithoutMetaIsSkipped(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "ses_torn"), 0o700))
	sessions, err := loadSessions(root, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	require.Empty(t, sessions)
}

type closingHarness struct {
	blockingHarness
	closed *bool
}

func (h closingHarness) Close() error {
	*h.closed = true
	return nil
}

func TestShutdownClosesHarness(t *testing.T) {
	closed := false
	srv, err := New(closingHarness{closed: &closed}, t.TempDir(), "secret", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	srv.Shutdown()
	require.True(t, closed)
}

type funcHarness func(ctx context.Context, t Turn, emit func(agentapi.Event)) (string, error)

func (funcHarness) Configure(context.Context, string, agentapi.RunConfig) error { return nil }

func (f funcHarness) Run(ctx context.Context, t Turn, emit func(agentapi.Event)) (string, error) {
	return f(ctx, t, emit)
}

// waitIdle blocks until the session's turn has ended.
func waitIdle(t *testing.T, hc *http.Client, id string) {
	t.Helper()
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/wait", "").StatusCode)
}

// An event that cannot be persisted is never published and fails the turn, so
// its ID is not handed out twice.
func TestPersistFailureFailsTurn(t *testing.T) {
	root := t.TempDir()
	var eventsPath string
	h := funcHarness(func(ctx context.Context, _ Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: "lost"})
		if err := os.Chmod(eventsPath, 0o600); err != nil {
			return "", err
		}
		<-ctx.Done()
		return "", ctx.Err()
	})
	srv, err := New(h, root, "secret", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc, "/w")
	eventsPath = filepath.Join(root, id, "events.jsonl")
	require.NoError(t, os.WriteFile(eventsPath, nil, 0o400))

	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"text":"x"}`).StatusCode)
	waitIdle(t, hc, id)

	sess := srv.sessions[id]
	sess.mu.Lock()
	defer sess.mu.Unlock()
	require.Len(t, sess.events, 1, "the lost event is not published")
	require.Equal(t, "1", sess.events[0].ID)
	require.Equal(t, agentapi.EventError, sess.events[0].Kind)
	require.Contains(t, sess.events[0].Text, "could not persist")
}

// A cursor past the end of the log is refused so the client resets it.
func TestEventsCursorPastEnd(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	id := newSession(t, hc, "/w")
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable,
		request(t, hc, http.MethodGet, "/v1/sessions/"+id+"/events?after=3", "").StatusCode)
}

// An abort that lands after the harness returned cleanly keeps the turn
// completed.
func TestLateAbortKeepsCompletedTurn(t *testing.T) {
	var hc *http.Client
	var id string
	h := funcHarness(func(context.Context, Turn, func(agentapi.Event)) (string, error) {
		request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/abort", "")
		return "", nil
	})
	srv, err := New(h, t.TempDir(), "secret", slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc = pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id = newSession(t, hc, "/w")

	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"text":"x"}`).StatusCode)
	waitIdle(t, hc, id)

	sess := srv.sessions[id]
	sess.mu.Lock()
	defer sess.mu.Unlock()
	require.Len(t, sess.events, 1)
	require.Equal(t, agentapi.EventTurnEnd, sess.events[0].Kind)
}

func TestHistoryKeepsOnlyFinalAnswer(t *testing.T) {
	part := func(text string) agentapi.Event { return agentapi.Event{Kind: agentapi.EventMessagePart, Text: text} }
	tool := agentapi.Event{Kind: agentapi.EventToolCall, Tool: "read"}
	result := agentapi.Event{Kind: agentapi.EventToolResult, Text: "ok"}
	thinking := agentapi.Event{Kind: agentapi.EventThinking, Text: "hmm"}
	end := agentapi.Event{Kind: agentapi.EventTurnEnd}
	for name, tc := range map[string]struct {
		events []agentapi.Event
		want   string
	}{
		"text after the last tool call replaces earlier text": {
			[]agentapi.Event{part("I'll look"), tool, result, part("final"), thinking, part("answer"), end}, "final\nanswer"},
		"a turn ending on a tool call keeps the text before it": {
			[]agentapi.Event{part("the reply"), tool, result, end}, "the reply"},
		"turn_end text wins": {
			[]agentapi.Event{part("I'll look"), tool, part("final"), {Kind: agentapi.EventTurnEnd, Text: "result"}}, "result"},
	} {
		t.Run(name, func(t *testing.T) {
			h := funcHarness(func(_ context.Context, _ Turn, emit func(agentapi.Event)) (string, error) {
				for _, e := range tc.events {
					emit(e)
				}
				return "", nil
			})
			srv, err := New(h, t.TempDir(), "secret", slog.New(slog.DiscardHandler))
			require.NoError(t, err)
			t.Cleanup(srv.Shutdown)
			hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
			id := newSession(t, hc, "/w")

			require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"text":"x"}`).StatusCode)
			waitIdle(t, hc, id)

			sess := srv.sessions[id]
			sess.mu.Lock()
			defer sess.mu.Unlock()
			require.Equal(t, "assistant", sess.messages[len(sess.messages)-1].Role)
			require.Equal(t, tc.want, sess.messages[len(sess.messages)-1].Text)
			// The published and persisted turn_end carries the same answer.
			last := sess.events[len(sess.events)-1]
			require.Equal(t, agentapi.EventTurnEnd, last.Kind)
			require.Equal(t, tc.want, last.Text)
			var persisted []agentapi.Event
			require.NoError(t, readJSONL(filepath.Join(sess.dir, "events.jsonl"), &persisted))
			require.Equal(t, tc.want, persisted[len(persisted)-1].Text)
		})
	}
}

func TestOversizedPromptIs413(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	id := newSession(t, hc, "/w")
	body := `{"text":"` + strings.Repeat("x", maxPromptBytes) + `"}`
	require.Equal(t, http.StatusRequestEntityTooLarge,
		request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", body).StatusCode)
}
