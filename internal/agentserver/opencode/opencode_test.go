package opencode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

const (
	fixtureSessionID = "ses_1"
	fixturePromptID  = "msg_1"
	fixtureWorkdir   = "/work"
)

// fixture is a fake OpenCode V2 server.
type fixture struct {
	hc *http.Client

	mu sync.Mutex

	// handlerErrors records failures from the HTTP handler goroutine; the test
	// goroutine asserts them in cleanup. require.* is not safe from the handler.
	handlerErrors []error
	// requests lists "METHOD path" in arrival order.
	requests []string

	createBody map[string]any
	promptBody map[string]any

	attachStatus int
	attachID     string

	// busEvents are the raw SSE data payloads of /api/event.
	busEvents []string
	busStatus int
	busHold   bool

	waitStatus int
	waitHold   bool

	interruptStatus int
	interruptBody   []byte
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		attachStatus:    http.StatusOK,
		attachID:        fixtureSessionID,
		busStatus:       http.StatusOK,
		interruptStatus: http.StatusOK,
	}
	f.hc = pipenet.Serve(t.Cleanup, http.HandlerFunc(f.handle), nil)
	t.Cleanup(func() {
		f.mu.Lock()
		errs := append([]error(nil), f.handlerErrors...)
		f.mu.Unlock()
		for _, err := range errs {
			require.NoError(t, err)
		}
	})
	return f
}

func (f *fixture) recordError(err error) {
	f.mu.Lock()
	f.handlerErrors = append(f.handlerErrors, err)
	f.mu.Unlock()
}

func (f *fixture) requestLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requests...)
}

func (f *fixture) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+r.URL.Path)
	f.mu.Unlock()

	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/session":
		body, err := decodeJSON(r.Body)
		if err != nil {
			f.recordError(fmt.Errorf("decode create body: %w", err))
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.createBody = body
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{"id": fixtureSessionID}})

	case r.Method == http.MethodGet && r.URL.Path == "/api/session/"+fixtureSessionID:
		f.mu.Lock()
		status, id := f.attachStatus, f.attachID
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{
			"id":       id,
			"location": map[string]any{"directory": fixtureWorkdir},
		}})

	case r.Method == http.MethodPost && r.URL.Path == "/api/session/"+fixtureSessionID+"/prompt":
		body, err := decodeJSON(r.Body)
		if err != nil {
			f.recordError(fmt.Errorf("decode prompt body: %w", err))
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.promptBody = body
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{"id": fixturePromptID}})

	case r.Method == http.MethodGet && r.URL.Path == "/api/event":
		if r.URL.RawQuery != "" {
			f.recordError(fmt.Errorf("the live bus takes no query, got %q", r.URL.RawQuery))
		}
		f.mu.Lock()
		status, events, hold := f.busStatus, append([]string(nil), f.busEvents...), f.busHold
		f.mu.Unlock()
		serveSSE(w, r, status, events, hold)

	case r.Method == http.MethodPost && r.URL.Path == "/api/experimental/session/"+fixtureSessionID+"/wait":
		f.mu.Lock()
		status, hold := f.waitStatus, f.waitHold
		f.mu.Unlock()
		if status != 0 && status != http.StatusOK && status != http.StatusNoContent {
			writeError(w, status)
			return
		}
		if hold {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodPost && r.URL.Path == "/api/session/"+fixtureSessionID+"/interrupt":
		f.mu.Lock()
		status := f.interruptStatus
		interruptBody := append([]byte(nil), f.interruptBody...)
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		if interruptBody != nil {
			_, _ = w.Write(interruptBody)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"interrupted": true})

	default:
		http.NotFound(w, r)
	}
}

// serveSSE streams events as SSE frames, then holds the stream open until the
// client leaves when hold is set.
func serveSSE(w http.ResponseWriter, r *http.Request, status int, events []string, hold bool) {
	if status != http.StatusOK {
		writeError(w, status)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for _, event := range events {
		_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
		if flusher != nil {
			flusher.Flush()
		}
	}
	if hold {
		<-r.Context().Done()
	}
}

func decodeJSON(body io.Reader) (map[string]any, error) {
	var out map[string]any
	if err := json.NewDecoder(body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError returns a deliberately large body so tests can prove error text
// is bounded.
func writeError(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"_tag":"UnknownError","message":"` + strings.Repeat("x", 4096) + `"}`))
}

// sseEvent builds one durable event envelope for the fixture. data always
// carries sessionID, as the upstream Base schema does.
func sseEvent(seq int, eventType, sessionID string, data map[string]any) string {
	envelope := map[string]any{
		"id":      fmt.Sprintf("evt_%d", seq),
		"created": int64(1760000000000 + seq),
		"type":    eventType,
		"durable": map[string]any{
			"aggregateID": sessionID,
			"seq":         seq,
			"version":     1,
		},
		"data": mergeData(sessionID, data),
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func mustEvents(t *testing.T, s *session) <-chan agentapi.Event {
	t.Helper()
	ch, err := s.events(t.Context())
	require.NoError(t, err)
	return ch
}

func collect(t *testing.T, ch <-chan agentapi.Event) []agentapi.Event {
	t.Helper()
	var events []agentapi.Event
	for {
		select {
		case event, ok := <-ch:
			if !ok {
				return events
			}
			events = append(events, event)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for events")
		}
	}
}

// eventSeqs reads each event's fixture seq back from its time: sseEvent sets
// created to 1760000000000+seq.
func eventSeqs(events []agentapi.Event) []int64 {
	seqs := make([]int64, len(events))
	for i, event := range events {
		seqs[i] = event.Time.UnixMilli() - 1760000000000
	}
	return seqs
}

// nextEvent waits for one event.
func nextEvent(t *testing.T, ch <-chan agentapi.Event) agentapi.Event {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for an event")
		return agentapi.Event{}
	}
}

// requireClosed waits for ch to close.
func requireClosed(t *testing.T, ch <-chan agentapi.Event) {
	t.Helper()
	select {
	case _, ok := <-ch:
		require.False(t, ok, "channel must close")
	case <-time.After(3 * time.Second):
		t.Fatal("channel did not close")
	}
}

// readFrames runs the stream reader over a raw SSE body.
func readFrames(t *testing.T, body io.Reader) []agentapi.Event {
	t.Helper()
	ch := make(chan agentapi.Event)
	go func() {
		defer close(ch)
		r := eventReader{sessionID: fixtureSessionID, out: ch}
		r.read(t.Context(), body)
	}()
	return collect(t, ch)
}

func startSession(t *testing.T, f *fixture) *session {
	t.Helper()
	s, err := createSession(t.Context(), f.hc, fixtureWorkdir, "anthropic/claude-sonnet#fast", "build")
	require.NoError(t, err)
	return s
}

func TestSessionLifecycle(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{
		sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "answer", "assistantMessageID": "msg_2"}),
		sseEvent(2, eventToolInputStarted, fixtureSessionID, map[string]any{
			"id": "call_1", "name": "read", "assistantMessageID": "msg_2",
		}),
		sseEvent(3, eventToolCalled, fixtureSessionID, map[string]any{
			"id": "call_1", "input": map[string]any{"path": "a.txt"}, "executed": true,
		}),
		sseEvent(4, eventToolSuccess, fixtureSessionID, map[string]any{
			"id":       "call_1",
			"content":  []map[string]any{{"type": "text", "text": "file body"}},
			"executed": true,
		}),
		sseEvent(5, eventExecutionSucceeded, fixtureSessionID, nil),
	}

	s := startSession(t, f)
	require.Equal(t, fixtureSessionID, s.id)

	location, ok := f.createBody["location"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, fixtureWorkdir, location["directory"])
	require.Equal(t, "build", f.createBody["agent"])
	model, ok := f.createBody["model"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "anthropic", model["providerID"])
	require.Equal(t, "claude-sonnet", model["id"])
	require.Equal(t, "fast", model["variant"])

	messageID, err := s.sendPrompt(t.Context(), "hello")
	require.NoError(t, err)
	require.Equal(t, fixturePromptID, messageID)
	require.Equal(t, "hello", f.promptBody["text"])

	events := collect(t, mustEvents(t, s))
	require.Equal(t, []int64{1, 3, 4, 5}, eventSeqs(events))

	require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
	require.Equal(t, "answer", events[0].Text)
	require.Equal(t, time.UnixMilli(1760000000001), events[0].Time)

	// The tool name comes from the unforwarded input.started event.
	require.Equal(t, agentapi.EventToolCall, events[1].Kind)
	require.Equal(t, "call_1", events[1].CallID)
	require.Equal(t, "read", events[1].Tool)
	require.JSONEq(t, `{"path":"a.txt"}`, string(events[1].Input))
	require.Contains(t, events[1].Text, `{"path":"a.txt"}`)

	require.Equal(t, agentapi.EventToolResult, events[2].Kind)
	require.Equal(t, "call_1", events[2].CallID)
	require.Equal(t, "read", events[2].Tool)
	require.Equal(t, "file body", events[2].Text)

	require.Equal(t, agentapi.EventTurnEnd, events[3].Kind)
	require.Empty(t, events[3].Text)
	require.Equal(t, time.UnixMilli(1760000000005), events[3].Time)
	require.JSONEq(t, f.busEvents[4], string(events[3].Raw))

	require.NoError(t, s.abort(t.Context()))
}

func TestCreateSessionWithoutModel(t *testing.T) {
	f := newFixture(t)
	_, err := createSession(t.Context(), f.hc, fixtureWorkdir, "", "")
	require.NoError(t, err)
	require.NotContains(t, f.createBody, "model")
	require.NotContains(t, f.createBody, "agent")
}

func TestCreateSessionRejectsEmptyWorkdir(t *testing.T) {
	f := newFixture(t)
	for _, workdir := range []string{"", "   "} {
		_, err := createSession(t.Context(), f.hc, workdir, "", "")
		require.ErrorIs(t, err, errWorkdirRequired, "workdir %q", workdir)
	}
	require.Empty(t, f.createBody)
}

func TestAttachExistingSession(t *testing.T) {
	f := newFixture(t)
	f.attachID = "ses_server"

	s, err := attach(t.Context(), f.hc, fixtureSessionID)
	require.NoError(t, err)
	require.Equal(t, "ses_server", s.id, "server data.id is canonical")
}

func TestAttachNotFound(t *testing.T) {
	f := newFixture(t)
	f.attachStatus = http.StatusNotFound

	_, err := attach(t.Context(), f.hc, fixtureSessionID)
	require.ErrorIs(t, err, errSessionGone)
	require.Contains(t, err.Error(), "attach session")
	require.Contains(t, err.Error(), "HTTP 404")
}

func TestAttachRejectsEmptySessionID(t *testing.T) {
	f := newFixture(t)
	_, err := attach(t.Context(), f.hc, " ")
	require.ErrorIs(t, err, errEmptySessionID)
}

func TestWaitIdle(t *testing.T) {
	t.Run("returns when the agent loop is idle", func(t *testing.T) {
		f := newFixture(t)
		require.NoError(t, startSession(t, f).waitIdle(t.Context()))
	})
	t.Run("session gone", func(t *testing.T) {
		f := newFixture(t)
		f.waitStatus = http.StatusNotFound
		require.ErrorIs(t, startSession(t, f).waitIdle(t.Context()), errSessionGone)
	})
	t.Run("other errors surface", func(t *testing.T) {
		f := newFixture(t)
		f.waitStatus = http.StatusInternalServerError
		err := startSession(t, f).waitIdle(t.Context())
		require.Error(t, err)
		require.Contains(t, err.Error(), "wait for idle")
	})
	t.Run("cancellation surfaces", func(t *testing.T) {
		f := newFixture(t)
		f.waitHold = true
		s := startSession(t, f)
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, s.waitIdle(ctx), context.DeadlineExceeded, "a busy session must block until the caller's budget expires")
	})
}

func TestEventsFilteredToSession(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{
		sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "mine"}),
		sseEvent(2, eventTextEnded, "ses_other", map[string]any{"text": "theirs"}),
		sseEvent(3, eventToolFailed, fixtureSessionID, map[string]any{
			"id": "call_2", "error": map[string]any{"type": "ToolError", "message": "boom"},
		}),
		sseEvent(4, eventExecutionSucceeded, "ses_other", nil),
	}
	events := collect(t, mustEvents(t, startSession(t, f)))
	require.Equal(t, []int64{1, 3}, eventSeqs(events))
	require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
	require.Equal(t, agentapi.EventToolResult, events[1].Kind)
	require.Equal(t, "boom", events[1].Text)
	require.Equal(t, "call_2", events[1].CallID)
}

func TestEventsReasoningEnded(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{
		sseEvent(1, eventReasoningEnded, fixtureSessionID, map[string]any{
			"text": "let me think", "assistantMessageID": "msg_1", "ordinal": 0,
		}),
		sseEvent(2, eventExecutionSucceeded, fixtureSessionID, nil),
	}
	events := collect(t, mustEvents(t, startSession(t, f)))
	require.Equal(t, []int64{1, 2}, eventSeqs(events))
	require.Equal(t, agentapi.EventThinking, events[0].Kind)
	require.Equal(t, "let me think", events[0].Text)
}

func TestEventsSumUsagePerModel(t *testing.T) {
	sonnet := map[string]any{"providerID": "anthropic", "id": "claude-sonnet-4-5"}
	haiku := map[string]any{"providerID": "anthropic", "id": "claude-haiku-4-5"}
	tokens := func(input, output, reasoning, read, write int) map[string]any {
		return map[string]any{"input": input, "output": output, "reasoning": reasoning, "cache": map[string]any{"read": read, "write": write}}
	}
	usageEvents := []string{
		sseEvent(1, eventStepStarted, fixtureSessionID, map[string]any{"assistantMessageID": "msg_2", "agent": "build", "model": sonnet, "started": 1760000000001}),
		sseEvent(2, eventTextEnded, fixtureSessionID, map[string]any{"assistantMessageID": "msg_2", "ordinal": 0, "text": "looking"}),
		sseEvent(3, eventStepEnded, fixtureSessionID, map[string]any{"assistantMessageID": "msg_2", "finish": "tool-calls", "cost": 0.0123, "tokens": tokens(1500, 200, 50, 8000, 1200)}),
		sseEvent(4, eventStepStarted, fixtureSessionID, map[string]any{"assistantMessageID": "msg_3", "agent": "build", "model": sonnet, "started": 1760000000004}),
		sseEvent(5, eventStepFailed, fixtureSessionID, map[string]any{
			"assistantMessageID": "msg_3", "error": map[string]any{"type": "APIError", "message": "overloaded"},
			"cost": 0.0011, "tokens": tokens(300, 0, 0, 9200, 0),
		}),
		sseEvent(6, eventStepStarted, fixtureSessionID, map[string]any{"assistantMessageID": "msg_4", "agent": "build", "model": sonnet, "started": 1760000000006}),
		sseEvent(7, eventStepFailed, fixtureSessionID, map[string]any{
			"assistantMessageID": "msg_4", "error": map[string]any{"type": "APIError", "message": "reset before usage"},
		}),
		sseEvent(8, eventCompactionEnded, fixtureSessionID, map[string]any{"reason": "auto", "model": haiku, "text": "summary", "cost": 0.002, "tokens": tokens(12000, 400, 0, 0, 0)}),
		sseEvent(9, eventStepEnded, "ses_other", map[string]any{"assistantMessageID": "msg_9", "finish": "stop", "cost": 1, "tokens": tokens(1, 1, 1, 1, 1)}),
		sseEvent(10, eventStepEnded, fixtureSessionID, map[string]any{"assistantMessageID": "msg_5", "cost": "not a number"}),
	}
	want := []agentapi.Usage{
		{Model: "anthropic/claude-sonnet-4-5", InputTokens: 1800, OutputTokens: 250, CacheReadTokens: 17200, CacheWriteTokens: 1200, CostUSDTicks: 134_000_000},
		{Model: "anthropic/claude-haiku-4-5", InputTokens: 12000, OutputTokens: 400, CostUSDTicks: 20_000_000},
	}
	tests := []struct {
		name     string
		terminal string
		kind     agentapi.EventKind
	}{
		{"succeeded", sseEvent(11, eventExecutionSucceeded, fixtureSessionID, nil), agentapi.EventTurnEnd},
		{"failed", sseEvent(11, eventExecutionFailed, fixtureSessionID, map[string]any{"error": map[string]any{"type": "APIError", "message": "overloaded"}}), agentapi.EventError},
		{"interrupted", sseEvent(11, eventExecutionInterrupted, fixtureSessionID, map[string]any{"reason": "user"}), agentapi.EventError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.busEvents = append(append([]string(nil), usageEvents...), tc.terminal)
			events := collect(t, mustEvents(t, startSession(t, f)))
			require.Equal(t, []int64{2, 11}, eventSeqs(events), "usage events map to nothing themselves; a malformed one is skipped")
			require.Nil(t, events[0].Usage)
			require.Equal(t, tc.kind, events[1].Kind)
			require.Equal(t, want, events[1].Usage)
		})
	}
}

func TestEventsTerminalUsageIsACopy(t *testing.T) {
	out := make(chan agentapi.Event, 1)
	r := &eventReader{sessionID: fixtureSessionID, out: out}
	step := sseEvent(1, eventStepEnded, fixtureSessionID, map[string]any{
		"assistantMessageID": "msg_1", "model": map[string]any{"providerID": "p", "id": "m"}, "tokens": map[string]any{"input": 10},
	})
	require.True(t, r.dispatch(t.Context(), step))
	require.True(t, r.dispatch(t.Context(), sseEvent(2, eventExecutionSucceeded, fixtureSessionID, nil)))
	require.True(t, r.dispatch(t.Context(), step))
	require.Equal(t, []agentapi.Usage{{Model: "p/m", InputTokens: 10}}, (<-out).Usage)
}

func TestEventsHTTPError(t *testing.T) {
	f := newFixture(t)
	f.busStatus = http.StatusServiceUnavailable
	ch, err := startSession(t, f).events(t.Context())
	require.Nil(t, ch)
	require.Error(t, err)
	require.Contains(t, err.Error(), "HTTP 503")
	require.Less(t, len(err.Error()), 700, "error body must be bounded")
}

func TestReadEventsJoinsMultilineData(t *testing.T) {
	// One envelope split across several data: lines at a safe JSON boundary.
	payload := sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "joined"})
	frames := ": heartbeat\n" + "data: " + strings.ReplaceAll(payload, `,"`, ",\ndata: \"") + "\n\n"

	events := readFrames(t, strings.NewReader(frames))
	require.Len(t, events, 1)
	require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
	require.Equal(t, "joined", events[0].Text)
}

func TestEventsMalformedPayloadEmitsError(t *testing.T) {
	tests := []struct {
		name   string
		events []string
	}{
		{name: "after an event", events: []string{sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "ok"}), `{"id":`}},
		{name: "first frame", events: []string{`not json`}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.busEvents = tt.events
			events := collect(t, mustEvents(t, startSession(t, f)))
			require.Len(t, events, len(tt.events))
			last := events[len(events)-1]
			require.Equal(t, agentapi.EventError, last.Kind)
			require.Contains(t, last.Text, "invalid event payload")
		})
	}
}

// A known event with an unexpected data shape stops the stream with an error
// rather than silently truncating the transcript.
func TestEventsMalformedKnownDataEmitsError(t *testing.T) {
	f := newFixture(t)
	malformed := fmt.Sprintf(
		`{"id":"evt_9","created":1760000000009,"type":%q,"durable":{"aggregateID":%q,"seq":9,"version":1},"data":{"sessionID":%q,"text":123}}`,
		eventTextEnded, fixtureSessionID, fixtureSessionID)
	f.busEvents = []string{
		sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "kept"}),
		malformed,
	}
	events := collect(t, mustEvents(t, startSession(t, f)))
	require.Len(t, events, 2)
	require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
	require.Equal(t, agentapi.EventError, events[1].Kind)
	require.Contains(t, events[1].Text, "invalid")
	require.Contains(t, events[1].Text, eventTextEnded)
	require.Contains(t, events[1].Text, "cannot unmarshal")
}

type failingReader struct {
	data   []byte
	served bool
}

func (r *failingReader) Read(p []byte) (int, error) {
	if !r.served {
		r.served = true
		return copy(p, r.data), nil
	}
	return 0, errors.New("boom")
}

func TestEventsReadFailureEmitsError(t *testing.T) {
	payload := []byte("data: " + sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "partial"}) + "\n\n")
	events := readFrames(t, &failingReader{data: payload})
	require.Len(t, events, 2)
	require.Equal(t, agentapi.EventMessagePart, events[0].Kind)
	require.Equal(t, agentapi.EventError, events[1].Kind)
	require.Contains(t, events[1].Text, "boom")
}

func TestEventsCancelClosesChannel(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{
		sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "first"}),
	}
	f.busHold = true

	ctx, cancel := context.WithCancel(t.Context())
	ch, err := startSession(t, f).events(ctx)
	require.NoError(t, err)
	require.Equal(t, "first", nextEvent(t, ch).Text)

	cancel()
	requireClosed(t, ch)
}

func TestAbortError(t *testing.T) {
	f := newFixture(t)
	f.interruptStatus = http.StatusInternalServerError
	err := startSession(t, f).abort(t.Context())
	require.Error(t, err)
	require.Contains(t, err.Error(), "HTTP 500")
	require.Less(t, len(err.Error()), 700, "error body must be bounded")
}

// Discarded response bodies are read with a bound.
func TestAbortBoundsResponseDrain(t *testing.T) {
	f := newFixture(t)
	f.interruptBody = bytes.Repeat([]byte("x"), 20<<20)
	s := startSession(t, f)

	done := make(chan error, 1)
	go func() { done <- s.abort(t.Context()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("abort hung draining an oversized response body")
	}
}

func TestMapEventPermission(t *testing.T) {
	payload, err := json.Marshal(map[string]any{
		"id":      "evt_per",
		"created": 1760000000000,
		"type":    eventPermissionAsked,
		"data": map[string]any{
			"sessionID": fixtureSessionID,
			"action":    "bash",
			"resources": []string{"rm -rf build", "make"},
		},
	})
	require.NoError(t, err)

	event, ok := mapParsedEvent(t, payload)
	require.True(t, ok)
	require.Equal(t, agentapi.EventPermission, event.Kind)
	require.Equal(t, "bash rm -rf build, make", event.Text)
}

func TestMapEventTerminalErrors(t *testing.T) {
	failed := mapEventPayload(t, eventExecutionFailed, map[string]any{
		"error": map[string]any{"type": "APIError", "message": "model exploded"},
	})
	event, ok := mapParsedEvent(t, failed)
	require.True(t, ok)
	require.Equal(t, agentapi.EventError, event.Kind)
	require.Equal(t, "model exploded", event.Text)

	interrupted := mapEventPayload(t, eventExecutionInterrupted, map[string]any{"reason": "user"})
	event, ok = mapParsedEvent(t, interrupted)
	require.True(t, ok)
	require.Equal(t, agentapi.EventError, event.Kind)
	require.True(t, event.Cancelled)
	require.Equal(t, "user", event.Text)
}

func TestMapEventToolSuccessFallsBackToJSON(t *testing.T) {
	payload := mapEventPayload(t, eventToolSuccess, map[string]any{
		"id":      "call_1",
		"content": []map[string]any{{"type": "file", "uri": "file://a.txt", "mime": "text/plain"}},
	})
	event, ok := mapParsedEvent(t, payload)
	require.True(t, ok)
	require.Equal(t, agentapi.EventToolResult, event.Kind)
	require.Contains(t, event.Text, `"type":"file"`)
	require.Contains(t, event.Text, "file://a.txt")
}

func TestMapEventToolSuccessFiles(t *testing.T) {
	payload := mapEventPayload(t, eventToolSuccess, map[string]any{
		"id": "call_1",
		"content": []map[string]any{
			{"type": "text", "text": "wrote 2 files"},
			{"type": "file", "uri": "/workspace/out.png", "mime": "image/png", "name": "out.png"},
			{"type": "file", "uri": "/workspace/data.csv", "mime": "text/csv"},
		},
	})
	event, ok := mapParsedEvent(t, payload)
	require.True(t, ok)
	require.Equal(t, agentapi.EventToolResult, event.Kind)
	require.Equal(t, "wrote 2 files", event.Text)
	require.Equal(t, []agentapi.File{
		{URI: "/workspace/out.png", MIME: "image/png", Name: "out.png"},
		{URI: "/workspace/data.csv", MIME: "text/csv"},
	}, event.Files)

	textOnly := mapEventPayload(t, eventToolSuccess, map[string]any{
		"id":      "call_2",
		"content": []map[string]any{{"type": "text", "text": "no files"}},
	})
	event, ok = mapParsedEvent(t, textOnly)
	require.True(t, ok)
	require.Equal(t, "no files", event.Text)
	require.Empty(t, event.Files)
}

func mapEventPayload(t *testing.T, eventType string, data map[string]any) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"id":      "evt_1",
		"created": 1760000000001,
		"type":    eventType,
		"durable": map[string]any{"aggregateID": fixtureSessionID, "seq": 1, "version": 1},
		"data":    mergeData(fixtureSessionID, data),
	})
	require.NoError(t, err)
	return payload
}

func mapParsedEvent(t *testing.T, payload []byte) (agentapi.Event, bool) {
	t.Helper()
	envelope, err := parseEnvelope(payload)
	require.NoError(t, err)
	event, ok, mapErr := mapEnvelope(envelope)
	require.NoError(t, mapErr)
	return event, ok
}

func mergeData(sessionID string, data map[string]any) map[string]any {
	merged := map[string]any{"sessionID": sessionID}
	maps.Copy(merged, data)
	return merged
}

func TestMapEventUnknownTypes(t *testing.T) {
	for _, eventType := range []string{
		eventStepStarted,
		"session.retry.scheduled",
		"session.text.delta",
	} {
		payload, err := json.Marshal(map[string]any{
			"type": eventType,
			"data": map[string]any{"sessionID": fixtureSessionID},
		})
		require.NoError(t, err)
		_, ok := mapParsedEvent(t, payload)
		require.False(t, ok, "type %q must not map", eventType)
	}
}

func TestModelRefParsing(t *testing.T) {
	tests := []struct {
		input   string
		want    modelRef
		wantErr bool
	}{
		{input: "anthropic/claude-sonnet", want: modelRef{ProviderID: "anthropic", ID: "claude-sonnet"}},
		{input: "openai/gpt-5#high", want: modelRef{ProviderID: "openai", ID: "gpt-5", Variant: "high"}},
		{input: "", wantErr: true},
		{input: "no-provider", wantErr: true},
		{input: "/missing-provider", wantErr: true},
		{input: "provider/", wantErr: true},
		{input: "provider/model#", wantErr: true},
		{input: "provider/model#a#b", wantErr: true},
	}
	for _, test := range tests {
		got, err := parseModelRef(test.input)
		if test.wantErr {
			require.Error(t, err, "input %q", test.input)
			continue
		}
		require.NoError(t, err, "input %q", test.input)
		require.Equal(t, test.want, got, "input %q", test.input)
	}
}

// TestEventNamesAreConstants pins the V2 event strings and checks no other Go
// file under internal/ spells them as literals. The expected strings live in
// testdata so this file does not contain them itself.
func TestEventNamesAreConstants(t *testing.T) {
	want := loadEventNames(t)
	require.NotEmpty(t, want)

	assertEventConstants(t, want)
	assertNoEventNameLiterals(t, want)
}

func loadEventNames(t *testing.T) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "event_names.json"))
	require.NoError(t, err)
	var want map[string]string
	require.NoError(t, json.Unmarshal(raw, &want))
	return want
}

func assertEventConstants(t *testing.T, want map[string]string) {
	t.Helper()
	file, err := parseGoFile("events.go")
	require.NoError(t, err)

	got := map[string]string{}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range valueSpec.Names {
				if i >= len(valueSpec.Values) {
					continue
				}
				literal, ok := valueSpec.Values[i].(*ast.BasicLit)
				if !ok || literal.Kind != token.STRING {
					continue
				}
				value, err := strconv.Unquote(literal.Value)
				require.NoError(t, err)
				got[name.Name] = value
			}
		}
	}
	require.Equal(t, want, got)
}

func assertNoEventNameLiterals(t *testing.T, want map[string]string) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	eventsPath, err := filepath.Abs("events.go")
	require.NoError(t, err)

	known := make(map[string]struct{}, len(want))
	for _, name := range want {
		known[name] = struct{}{}
	}

	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		absolute, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		if absolute == eventsPath {
			return nil
		}
		file, err := parseGoFile(path)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			value, err := strconv.Unquote(literal.Value)
			if err != nil {
				return true
			}
			if _, ok := known[value]; ok {
				t.Errorf("%s: event name literal %q must live as a constant in events.go", path, value)
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
}

func parseGoFile(path string) (*ast.File, error) {
	source, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parser.ParseFile(token.NewFileSet(), path, source, 0)
}
