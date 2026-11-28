package agentserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

type blockingHarness struct{ started chan struct{} }

func (blockingHarness) Check(agentapi.RunConfig) error { return nil }

func (h blockingHarness) Run(ctx context.Context, _ Turn, _ func(agentapi.Event)) (string, error) {
	close(h.started)
	<-ctx.Done()
	return "", ctx.Err()
}

func serve(t *testing.T, h Harness, root, password string) *http.Client {
	t.Helper()
	srv, err := New(h, Config{Root: root, Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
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

// testConfig is the minimal valid run config.
const testConfig = `{"endpoint":{"name":"gw","type":"anthropic","base_url":"https://gw.example","auth_header":"x-api-key","model":"m"}}`

// newSession creates a session and configures it with testConfig.
func newSession(t *testing.T, hc *http.Client) string {
	t.Helper()
	resp := request(t, hc, http.MethodPost, "/v1/sessions", `{}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var s agentapi.Session
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&s))
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, "/v1/sessions/"+s.ID+"/config", testConfig).StatusCode)
	return s.ID
}

// eventLog reads the session's whole event log through the events stream.
func eventLog(t *testing.T, hc *http.Client, id string) []agentapi.Event {
	t.Helper()
	var latest agentapi.LatestEventResponse
	require.NoError(t, json.NewDecoder(request(t, hc, http.MethodGet, "/v1/sessions/"+id+"/events/latest", "").Body).Decode(&latest))
	if latest.ID == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/v1/sessions/"+id+"/events?after=0", nil)
	require.NoError(t, err)
	resp, err := hc.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var events []agentapi.Event
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		data, ok := strings.CutPrefix(scanner.Text(), "data: ")
		if !ok {
			continue
		}
		var e agentapi.Event
		require.NoError(t, json.Unmarshal([]byte(data), &e))
		if events = append(events, e); e.ID == latest.ID {
			return events
		}
	}
	t.Fatalf("event stream ended before event %s: %v", latest.ID, scanner.Err())
	return nil
}

func getSession(t *testing.T, hc *http.Client, id string) agentapi.Session {
	t.Helper()
	var s agentapi.Session
	require.NoError(t, json.NewDecoder(request(t, hc, http.MethodGet, "/v1/sessions/"+id, "").Body).Decode(&s))
	return s
}

func TestNewValidation(t *testing.T) {
	_, err := New(blockingHarness{}, Config{Root: t.TempDir(), Workdir: "/w"}, slog.New(slog.DiscardHandler))
	require.ErrorContains(t, err, "password")
	_, err = New(blockingHarness{}, Config{Root: t.TempDir(), Workdir: "relative", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.ErrorContains(t, err, "absolute")
}

func TestAuth(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "wrong")
	require.Equal(t, http.StatusUnauthorized, request(t, hc, http.MethodPost, "/v1/sessions", `{}`).StatusCode)
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodGet, "/healthz", "").StatusCode)
}

func TestCreateSessionValidation(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	require.Equal(t, http.StatusBadRequest, request(t, hc, http.MethodPost, "/v1/sessions", `not json`).StatusCode)
}

func TestConfigureValidation(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	path := "/v1/sessions/" + newSession(t, hc) + "/config"
	with := func(fields string) string { return strings.Replace(testConfig, "{", "{"+fields+",", 1) }
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, path, with(`"thinking_level":"high","service_tier":"priority"`)).StatusCode)
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, path, `{"thinking_level":"high"}`).StatusCode, "an endpoint is required")
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, path, with(`"thinking_level":"high --x"`)).StatusCode)
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, path, with(`"service_tier":"a\"b"`)).StatusCode)
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, path, with(`"mcp_servers":{"x":{"type":"local"}}`)).StatusCode)
}

type checkHarness struct {
	funcHarness
	err error
}

func (h checkHarness) Check(agentapi.RunConfig) error { return h.err }

// The session's config reaches every turn, also across a restart; a prompt
// before any config is refused, and a config the harness rejects is not kept.
func TestConfigReachesTurns(t *testing.T) {
	root := t.TempDir()
	var configs []agentapi.RunConfig
	run := funcHarness(func(_ context.Context, turn Turn, _ func(agentapi.Event)) (string, error) {
		configs = append(configs, turn.Config)
		return "", nil
	})
	h := &checkHarness{funcHarness: run}
	srv, err := New(h, Config{Root: root, Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	resp := request(t, hc, http.MethodPost, "/v1/sessions", `{}`)
	var unconfigured agentapi.Session
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&unconfigured))
	require.Equal(t, http.StatusConflict, request(t, hc, http.MethodPost, "/v1/sessions/"+unconfigured.ID+"/prompt", `{"id":"p0","text":"x"}`).StatusCode)

	id := newSession(t, hc)
	n := 0
	prompt := func(hc *http.Client) {
		n++
		body := fmt.Sprintf(`{"id":"p%d","text":"x"}`, n)
		require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", body).StatusCode)
		waitIdle(t, hc, id)
	}

	prompt(hc)
	high := strings.Replace(testConfig, `{"endpoint"`, `{"thinking_level":"high","endpoint"`, 1)
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/config", high).StatusCode)
	h.err = errors.New("no")
	require.Equal(t, http.StatusUnprocessableEntity, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/config", testConfig).StatusCode)
	prompt(hc)
	srv.Shutdown()

	hc = serve(t, run, root, "secret")
	prompt(hc)
	var base, want agentapi.RunConfig
	require.NoError(t, json.Unmarshal([]byte(testConfig), &base))
	require.NoError(t, json.Unmarshal([]byte(high), &want))
	require.Equal(t, []agentapi.RunConfig{base, want, want}, configs)
}

func TestFilePathsStayInWorkdir(t *testing.T) {
	workdir := filepath.Join(t.TempDir(), "w")
	srv, err := New(blockingHarness{}, Config{Root: t.TempDir(), Workdir: workdir, Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc)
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
	id := newSession(t, hc)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	<-h.started

	// Simulate a crash: the persisted meta still says busy.
	data, err := os.ReadFile(filepath.Join(root, id, "session.json"))
	require.NoError(t, err)
	require.Contains(t, string(data), `"busy":true`)
	snapshot := t.TempDir()
	require.NoError(t, os.CopyFS(snapshot, os.DirFS(root)))

	restarted := serve(t, blockingHarness{}, snapshot, "secret")
	s := getSession(t, restarted, id)
	require.False(t, s.Busy)
	events := eventLog(t, restarted, id)
	require.Len(t, events, 1)
	require.Equal(t, agentapi.EventError, events[0].Kind)
	require.Equal(t, "1", events[0].ID)
	require.Equal(t, &agentapi.Turn{PromptID: "p1", End: &events[0]}, s.Turn)
}

// A crash between the turn's terminal event and the busy=false save must not
// add a second terminal event on restart.
func TestRestartKeepsOneTerminalEvent(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "ses_x")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "session.json"), []byte(`{"id":"ses_x","workdir":"/w","busy":true,"turn_start":1,"turn":{"prompt_id":"p2","running":true}}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "events.jsonl"),
		[]byte(`{"id":"1","kind":"turn_end"}`+"\n"+`{"id":"2","kind":"message_part","text":"hi"}`+"\n"+`{"id":"3","kind":"turn_end"}`+"\n"), 0o600))
	hc := serve(t, blockingHarness{}, root, "secret")
	events := eventLog(t, hc, "ses_x")
	require.Len(t, events, 3, "the previous turn's terminal event does not count for the interrupted one")
	s := getSession(t, hc, "ses_x")
	require.False(t, s.Busy)
	require.Equal(t, &agentapi.Turn{PromptID: "p2", End: &events[2]}, s.Turn, "the logged terminal event becomes the turn's end")
}

// Shutting down under a running turn fails it; only a bridge abort cancels.
func TestShutdownFailsRunningTurnAndRefusesNewOnes(t *testing.T) {
	h := blockingHarness{started: make(chan struct{})}
	srv, err := New(h, Config{Root: t.TempDir(), Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	<-h.started

	srv.Shutdown()
	require.Equal(t, http.StatusServiceUnavailable, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p2","text":"y"}`).StatusCode)
	require.False(t, getSession(t, hc, id).Busy)
	events := eventLog(t, hc, id)
	require.Len(t, events, 1)
	require.Equal(t, agentapi.EventError, events[0].Kind)
	require.False(t, events[0].Cancelled, "a shutdown is not an abort")
}

func TestTornEventLogLineIsDropped(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "ses_x")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "session.json"), []byte(`{"id":"ses_x","workdir":"/w"}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "events.jsonl"),
		[]byte(`{"id":"1","kind":"turn_end"}`+"\n"+`{"id":"2","ki`), 0o600))
	require.Len(t, eventLog(t, serve(t, blockingHarness{}, root, "secret"), "ses_x"), 1)
}

// A crash between creating a session directory and writing session.json
// must not stop the server from starting.
func TestSessionWithoutMetaIsSkipped(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "ses_torn"), 0o700))
	_, err := New(blockingHarness{}, Config{Root: root, Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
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
	srv, err := New(closingHarness{closed: &closed}, Config{Root: t.TempDir(), Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	srv.Shutdown()
	require.True(t, closed)
}

type funcHarness func(ctx context.Context, t Turn, emit func(agentapi.Event)) (string, error)

func (funcHarness) Check(agentapi.RunConfig) error { return nil }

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
	srv, err := New(h, Config{Root: root, Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc)
	eventsPath = filepath.Join(root, id, "events.jsonl")
	require.NoError(t, os.WriteFile(eventsPath, nil, 0o400))

	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	waitIdle(t, hc, id)

	events := eventLog(t, hc, id)
	require.Len(t, events, 1, "the lost event is not published")
	require.Equal(t, "1", events[0].ID)
	require.Equal(t, agentapi.EventError, events[0].Kind)
	require.Contains(t, events[0].Text, "could not persist")
}

// A cursor past the end of the log is refused so the client resets it.
func TestEventsCursorPastEnd(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	id := newSession(t, hc)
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
	srv, err := New(h, Config{Root: t.TempDir(), Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc = pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id = newSession(t, hc)

	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	waitIdle(t, hc, id)

	events := eventLog(t, hc, id)
	require.Len(t, events, 1)
	require.Equal(t, agentapi.EventTurnEnd, events[0].Kind)
}

func TestTurnEndCarriesFinalAnswer(t *testing.T) {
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
			root := t.TempDir()
			srv, err := New(h, Config{Root: root, Workdir: "/w", Password: "secret"}, slog.New(slog.DiscardHandler))
			require.NoError(t, err)
			t.Cleanup(srv.Shutdown)
			hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
			id := newSession(t, hc)

			require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
			waitIdle(t, hc, id)

			// The published and persisted turn_end and the turn's end carry the answer.
			events := eventLog(t, hc, id)
			last := events[len(events)-1]
			require.Equal(t, agentapi.EventTurnEnd, last.Kind)
			require.Equal(t, tc.want, last.Text)
			srv.Shutdown()
			restarted := serve(t, h, root, "secret")
			persisted := eventLog(t, restarted, id)
			require.Equal(t, tc.want, persisted[len(persisted)-1].Text)
			require.Equal(t, last, *getSession(t, restarted, id).Turn.End)
		})
	}
}

func TestOversizedPromptIs413(t *testing.T) {
	hc := serve(t, blockingHarness{}, t.TempDir(), "secret")
	id := newSession(t, hc)
	body := `{"text":"` + strings.Repeat("x", maxJSONBodyBytes) + `"}`
	require.Equal(t, http.StatusRequestEntityTooLarge,
		request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", body).StatusCode)
}

// A repeat of the current turn's prompt ID is admitted without a new turn,
// while the turn runs and after it ended; another ID starts the next turn.
func TestPromptIDIsIdempotent(t *testing.T) {
	release := make(chan struct{})
	var turns atomic.Int32
	h := funcHarness(func(context.Context, Turn, func(agentapi.Event)) (string, error) {
		turns.Add(1)
		<-release
		return "", nil
	})
	hc := serve(t, h, t.TempDir(), "secret")
	id := newSession(t, hc)
	prompt := func(body string) int {
		return request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", body).StatusCode
	}

	require.Equal(t, http.StatusBadRequest, prompt(`{"text":"x"}`), "an ID is required")
	require.Equal(t, http.StatusBadRequest, prompt(`{"id":"a b","text":"x"}`))
	require.Nil(t, getSession(t, hc, id).Turn)
	require.Equal(t, http.StatusAccepted, prompt(`{"id":"p1","text":"x"}`))
	require.Equal(t, &agentapi.Turn{PromptID: "p1", Running: true}, getSession(t, hc, id).Turn)
	require.Equal(t, http.StatusAccepted, prompt(`{"id":"p1","text":"x"}`))
	require.Equal(t, http.StatusConflict, prompt(`{"id":"p2","text":"x"}`))
	close(release)
	waitIdle(t, hc, id)
	require.Equal(t, http.StatusAccepted, prompt(`{"id":"p1","text":"x"}`))
	turn := getSession(t, hc, id).Turn
	require.False(t, turn.Running)
	require.Equal(t, agentapi.EventTurnEnd, turn.End.Kind)
	require.Equal(t, int32(1), turns.Load())

	require.Equal(t, http.StatusAccepted, prompt(`{"id":"p2","text":"x"}`))
	waitIdle(t, hc, id)
	require.Equal(t, int32(2), turns.Load())
	require.Equal(t, "p2", getSession(t, hc, id).Turn.PromptID)
}

// A turn that fails after streaming part of an answer ends with its error,
// never with the partial answer.
func TestFailedTurnEndIsTheError(t *testing.T) {
	h := funcHarness(func(_ context.Context, _ Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: "partial"})
		return "", errors.New("model exploded")
	})
	hc := serve(t, h, t.TempDir(), "secret")
	id := newSession(t, hc)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	waitIdle(t, hc, id)

	end := getSession(t, hc, id).Turn.End
	require.Equal(t, agentapi.EventError, end.Kind)
	require.Equal(t, "model exploded", end.Text)
	require.Equal(t, "2", end.ID)
}

func TestCompactJSON(t *testing.T) {
	require.Equal(t, `{"a":1}`, CompactJSON([]byte(" {\"a\": 1}\n")))
	require.Equal(t, "not json", CompactJSON([]byte(" not json ")))
	require.Equal(t, "", CompactJSON(nil))
}

// A client that sees the terminal event can start the next turn at once, even
// when the harness lingers after emitting it.
func TestTurnEndMeansIdle(t *testing.T) {
	h := funcHarness(func(_ context.Context, _ Turn, emit func(agentapi.Event)) (string, error) {
		emit(agentapi.Event{Kind: agentapi.EventTurnEnd})
		time.Sleep(50 * time.Millisecond)
		return "", nil
	})
	hc := serve(t, h, t.TempDir(), "secret")
	id := newSession(t, hc)

	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/v1/sessions/"+id+"/events?after=0", nil)
	require.NoError(t, err)
	resp, err := hc.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), `"turn_end"`) {
			break
		}
	}
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p2","text":"y"}`).StatusCode)
}
