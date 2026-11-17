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
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/provider"
)

const (
	fixtureSessionID = "ses_1"
	fixturePromptID  = "msg_1"
	fixtureWorkdir   = "/work"
)

// Fake OpenCode V2 server; fixtureTransport mirrors the actor transport.
type fixture struct {
	t *testing.T
	s *httptest.Server

	mu sync.Mutex

	// handlerErrors records failures from the HTTP handler goroutine; the test
	// goroutine asserts them in cleanup. require.* is not safe from the handler.
	handlerErrors []error

	createBody map[string]any
	promptBody map[string]any

	attachN        int
	attachStatus   int
	attachID       string
	attachLocation string

	historyN        int
	historyStatus   int
	historyMessages []map[string]any

	logEvents []string // raw SSE data payloads
	logAfter  string
	logFollow string
	// Cursor the /api/event request carried (live-only on the real server; skip tests pass it via the session constructor).
	eventAfter string
	logStatus  int
	logHold    bool
	waitStatus int
	waitHold   bool

	interruptN      int
	interruptStatus int
	interruptBody   []byte

	historyBody []byte

	diffPatches []string
	diffStatus  int

	filePath   string
	fileQuery  url.Values
	fileBody   []byte
	fileStatus int

	writePath     string
	writeLocation string
	writeData     []byte
	writeStatus   int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		t:               t,
		attachStatus:    http.StatusOK,
		attachID:        fixtureSessionID,
		attachLocation:  fixtureWorkdir,
		historyStatus:   http.StatusOK,
		logStatus:       http.StatusOK,
		interruptStatus: http.StatusOK,
		diffStatus:      http.StatusOK,
		fileStatus:      http.StatusOK,
	}
	f.s = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.s.Close)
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

func (f *fixture) client() *http.Client {
	f.t.Helper()
	base, err := url.Parse(f.s.URL)
	require.NoError(f.t, err)
	return &http.Client{Transport: &fixtureTransport{base: base}}
}

// fixtureTransport resolves a relative provider request onto the fixture
// server, the way substrate.actorTransport resolves onto the router.
type fixtureTransport struct {
	base *url.URL
}

func (t *fixtureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	u := *r.URL
	u.Scheme = t.base.Scheme
	u.Host = t.base.Host
	r.URL = &u
	return http.DefaultTransport.RoundTrip(r)
}

func (f *fixture) handle(w http.ResponseWriter, r *http.Request) {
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
		f.attachN++
		status, id, location := f.attachStatus, f.attachID, f.attachLocation
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": map[string]any{
			"id":       id,
			"location": map[string]any{"directory": location},
		}})

	case r.Method == http.MethodGet && r.URL.Path == "/api/session/"+fixtureSessionID+"/context":
		f.mu.Lock()
		f.historyN++
		status := f.historyStatus
		messages := append([]map[string]any(nil), f.historyMessages...)
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		if messages == nil {
			messages = []map[string]any{}
		}
		f.mu.Lock()
		historyBody := append([]byte(nil), f.historyBody...)
		f.mu.Unlock()
		if historyBody != nil {
			_, _ = w.Write(historyBody)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": messages})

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
		// Live event bus; the real server can't replay from a cursor, so the fixture replays from `after` (documented extension).
		f.mu.Lock()
		f.eventAfter = r.URL.Query().Get("after")
		status, events, hold := f.logStatus, append([]string(nil), f.logEvents...), f.logHold
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		after := int64(-1)
		if f.eventAfter != "" {
			if n, err := strconv.ParseInt(f.eventAfter, 10, 64); err == nil {
				after = n
			}
		}
		for _, event := range events {
			if seq, ok := eventSeq(event); ok && seq <= after {
				continue
			}
			_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
			if flusher != nil {
				flusher.Flush()
			}
		}
		if hold {
			<-r.Context().Done()
		}

	case r.Method == http.MethodGet && r.URL.Path == "/api/experimental/session/"+fixtureSessionID+"/log":
		f.mu.Lock()
		f.logAfter = r.URL.Query().Get("after")
		f.logFollow = r.URL.Query().Get("follow")
		status, events, hold := f.logStatus, append([]string(nil), f.logEvents...), f.logHold
		f.mu.Unlock()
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
		f.interruptN++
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

	case r.Method == http.MethodGet && r.URL.Path == "/api/session/"+fixtureSessionID+"/diff":
		f.mu.Lock()
		patches, status := append([]string(nil), f.diffPatches...), f.diffStatus
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		data := make([]map[string]any, 0, len(patches))
		for i, patch := range patches {
			data = append(data, map[string]any{
				"file":      fmt.Sprintf("file-%d", i),
				"patch":     patch,
				"additions": 1,
				"deletions": 1,
				"status":    "modified",
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": data})

	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/fs/read/"):
		f.mu.Lock()
		f.filePath = strings.TrimPrefix(r.URL.Path, "/api/fs/read/")
		f.fileQuery = r.URL.Query()
		body, status := append([]byte(nil), f.fileBody...), f.fileStatus
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)

	case r.Method == http.MethodPost && r.URL.Path == "/api/experimental/fs/write":
		body, err := io.ReadAll(r.Body)
		if err != nil {
			f.recordError(fmt.Errorf("read write body: %w", err))
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.writePath = r.URL.Query().Get("path")
		f.writeLocation = r.URL.Query().Get("location[directory]")
		f.writeData = append([]byte(nil), body...)
		f.writeStatus = http.StatusOK
		status := f.writeStatus
		f.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"path": f.writePath})

	default:
		http.NotFound(w, r)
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

// sseEvent builds one durable session-log envelope for the fixture. data always
// carries sessionID, as the upstream Base schema does.
func sseEvent(seq int, eventType, sessionID string, data map[string]any) string {
	payload := mergeData(sessionID, data)
	envelope := map[string]any{
		"id":      fmt.Sprintf("evt_%d", seq),
		"created": int64(1760000000000 + seq),
		"type":    eventType,
		"durable": map[string]any{
			"aggregateID": sessionID,
			"seq":         seq,
			"version":     1,
		},
		"data": payload,
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

// historyMessage builds one projected session message as session.context
// returns it.
func historyMessage(id, messageType, text string, created int64) map[string]any {
	return map[string]any{
		"id":   id,
		"type": messageType,
		"text": text,
		"time": map[string]any{"created": created},
	}
}

// historyAssistant builds one assistant message with text blocks plus a
// non-text block that History must ignore.
func historyAssistant(id string, created int64, texts ...string) map[string]any {
	content := make([]map[string]any, 0, len(texts)+1)
	for _, text := range texts {
		content = append(content, map[string]any{"type": "text", "text": text})
	}
	content = append(content, map[string]any{"type": "reasoning", "text": "hidden"})
	return map[string]any{
		"id":      id,
		"type":    "assistant",
		"content": content,
		"time":    map[string]any{"created": created},
	}
}

func mustEvents(t *testing.T, session provider.Session, sinceID string) <-chan provider.Event {
	t.Helper()
	ch, err := session.Events(context.Background(), sinceID)
	require.NoError(t, err)
	return ch
}

func collect(t *testing.T, ch <-chan provider.Event) []provider.Event {
	t.Helper()
	var events []provider.Event
	for {
		select {
		case event, ok := <-ch:
			if !ok {
				return events
			}
			events = append(events, event)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for provider events")
		}
	}
}

func eventIDs(events []provider.Event) []string {
	ids := make([]string, len(events))
	for i, event := range events {
		ids[i] = event.ID
	}
	return ids
}

func eventSeq(payload string) (int64, bool) {
	var envelope struct {
		Durable *struct {
			Seq int64 `json:"seq"`
		} `json:"durable"`
	}
	if err := json.Unmarshal([]byte(payload), &envelope); err != nil || envelope.Durable == nil {
		return 0, false
	}
	return envelope.Durable.Seq, true
}

func startSession(t *testing.T, f *fixture) provider.Session {
	t.Helper()
	session, err := NewOpenCode(f.client()).Start(context.Background(), provider.SessionOpts{
		Model:   "anthropic/claude-sonnet#fast",
		Agents:  []string{"build"},
		Workdir: fixtureWorkdir,
	})
	require.NoError(t, err)
	return session
}

func TestSessionLifecycle(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "answer", "assistantMessageID": "msg_2"}),
		sseEvent(2, EventToolInputStarted, fixtureSessionID, map[string]any{
			"id": "call_1", "name": "read", "assistantMessageID": "msg_2",
		}),
		sseEvent(3, EventToolCalled, fixtureSessionID, map[string]any{
			"id": "call_1", "input": map[string]any{"path": "a.txt"}, "executed": true,
		}),
		sseEvent(4, EventToolSuccess, fixtureSessionID, map[string]any{
			"id":       "call_1",
			"content":  []map[string]any{{"type": "text", "text": "file body"}},
			"executed": true,
		}),
		sseEvent(5, EventExecutionSucceeded, fixtureSessionID, nil),
	}

	p := NewOpenCode(f.client())
	require.Equal(t, "opencode", p.Name())

	session := startSession(t, f)
	require.Equal(t, fixtureSessionID, session.SessionID())

	location, ok := f.createBody["location"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, fixtureWorkdir, location["directory"])
	require.Equal(t, "build", f.createBody["agent"])
	model, ok := f.createBody["model"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "anthropic", model["providerID"])
	require.Equal(t, "claude-sonnet", model["id"])
	require.Equal(t, "fast", model["variant"])

	messageID, err := session.SendPrompt(context.Background(), "hello")
	require.NoError(t, err)
	require.Equal(t, fixturePromptID, messageID)
	require.Equal(t, "hello", f.promptBody["text"])

	events := collect(t, mustEvents(t, session, ""))
	require.Len(t, events, 4)
	require.Equal(t, []string{"1", "3", "4", "5"}, eventIDs(events))

	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, "answer", events[0].Text)
	require.Equal(t, time.UnixMilli(1760000000001), events[0].Timestamp)

	// The tool name comes from session.tool.input.started (not forwarded);
	// the call carries the call id and the decoded input object.
	require.Equal(t, provider.EventToolCall, events[1].Kind)
	require.Equal(t, "call_1", events[1].CallID)
	require.Equal(t, "read", events[1].Tool)
	require.Equal(t, map[string]any{"path": "a.txt"}, events[1].Input)
	require.Contains(t, events[1].Text, `{"path":"a.txt"}`)

	require.Equal(t, provider.EventToolResult, events[2].Kind)
	require.Equal(t, "call_1", events[2].CallID)
	require.Equal(t, "read", events[2].Tool)
	require.Equal(t, "file body", events[2].Text)

	require.Equal(t, provider.EventTurnEnd, events[3].Kind)
	require.Empty(t, events[3].Text)
	require.Equal(t, time.UnixMilli(1760000000005), events[3].Timestamp)
	require.JSONEq(t, f.logEvents[4], string(events[3].Raw))

	require.NoError(t, session.Abort(context.Background()))
	require.Equal(t, 1, f.interruptN)
	require.NoError(t, session.Close(context.Background()))
}

func TestStartAgentSelection(t *testing.T) {
	f := newFixture(t)
	session, err := NewOpenCode(f.client()).Start(context.Background(), provider.SessionOpts{
		Agents:  []string{"first", "second"},
		Workdir: fixtureWorkdir,
	})
	require.NoError(t, err)
	require.Equal(t, fixtureSessionID, session.SessionID())
	require.Equal(t, "first", f.createBody["agent"])
	require.NotContains(t, f.createBody, "model")
}

func TestAttachExistingSession(t *testing.T) {
	f := newFixture(t)
	f.attachID = "ses_server"
	f.attachLocation = "/server/work"

	session, err := NewOpenCode(f.client()).Attach(context.Background(), fixtureSessionID, provider.SessionOpts{Workdir: "/fallback"})
	require.NoError(t, err)
	require.Equal(t, "ses_server", session.SessionID(), "server data.id is canonical")

	f.mu.Lock()
	require.Equal(t, 1, f.attachN)
	f.mu.Unlock()

	f.fileBody = []byte("data")
	_, err = session.FileContent(context.Background(), "a.txt")
	require.NoError(t, err)
	require.Equal(t, "/server/work", f.fileQuery.Get("location[directory]"),
		"workdir must come from the server location, not opts")
}

func TestAttachWorkdirFallback(t *testing.T) {
	f := newFixture(t)
	f.attachLocation = ""

	session, err := NewOpenCode(f.client()).Attach(context.Background(), fixtureSessionID, provider.SessionOpts{Workdir: "/fallback"})
	require.NoError(t, err)

	f.fileBody = []byte("data")
	_, err = session.FileContent(context.Background(), "a.txt")
	require.NoError(t, err)
	require.Equal(t, "/fallback", f.fileQuery.Get("location[directory]"))
}

func TestAttachRequiresWorkdir(t *testing.T) {
	f := newFixture(t)
	f.attachLocation = ""

	_, err := NewOpenCode(f.client()).Attach(context.Background(), fixtureSessionID, provider.SessionOpts{})
	require.ErrorIs(t, err, errWorkdirRequired)
}

func TestAttachNotFound(t *testing.T) {
	f := newFixture(t)
	f.attachStatus = http.StatusNotFound

	_, err := NewOpenCode(f.client()).Attach(context.Background(), fixtureSessionID, provider.SessionOpts{Workdir: fixtureWorkdir})
	require.Error(t, err)
	// The session reference is definitively gone: callers must classify it
	// with errors.Is and fall back to a fresh session instead of retrying.
	require.ErrorIs(t, err, provider.ErrSessionGone)
	require.Contains(t, err.Error(), "attach session")
	require.Contains(t, err.Error(), "HTTP 404")
}

func TestAttachRejectsEmptySessionID(t *testing.T) {
	f := newFixture(t)

	_, err := NewOpenCode(f.client()).Attach(context.Background(), " ", provider.SessionOpts{Workdir: fixtureWorkdir})
	require.ErrorIs(t, err, errEmptySessionID)
}

func TestStartRejectsEmptyWorkdir(t *testing.T) {
	f := newFixture(t)

	for _, workdir := range []string{"", "   "} {
		_, err := NewOpenCode(f.client()).Start(context.Background(), provider.SessionOpts{Workdir: workdir})
		require.ErrorIs(t, err, errWorkdirRequired, "workdir %q", workdir)
	}

	f.mu.Lock()
	require.Empty(t, f.createBody)
	f.mu.Unlock()
}

func TestHistory(t *testing.T) {
	f := newFixture(t)
	f.historyMessages = []map[string]any{
		historyMessage("msg_u1", "user", "first prompt", 1001),
		historyAssistant("msg_a1", 1002, "answer ", "one"),
		historyMessage("msg_sys", "system", "ignored system text", 1003),
		historyMessage("msg_u2", "user", "second prompt", 1004),
		historyAssistant("msg_a2", 1005, "answer two"),
	}

	session := startSession(t, f)
	messages, err := session.History(context.Background())
	require.NoError(t, err)
	require.Equal(t, []provider.Message{
		{ID: "msg_u1", Role: "user", Text: "first prompt", Timestamp: time.UnixMilli(1001)},
		{ID: "msg_a1", Role: "assistant", Text: "answer one", Timestamp: time.UnixMilli(1002)},
		{ID: "msg_u2", Role: "user", Text: "second prompt", Timestamp: time.UnixMilli(1004)},
		{ID: "msg_a2", Role: "assistant", Text: "answer two", Timestamp: time.UnixMilli(1005)},
	}, messages)

	f.mu.Lock()
	require.Equal(t, 1, f.historyN)
	f.mu.Unlock()
}

func TestHistoryError(t *testing.T) {
	f := newFixture(t)
	f.historyStatus = http.StatusNotFound
	session := startSession(t, f)

	_, err := session.History(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "history")
	require.Contains(t, err.Error(), "HTTP 404")
}

func TestSessionMethodsRejectAfterClose(t *testing.T) {
	f := newFixture(t)
	session := startSession(t, f)
	require.NoError(t, session.Close(context.Background()))

	_, err := session.SendPrompt(context.Background(), "hello")
	require.ErrorIs(t, err, provider.ErrSessionClosed)

	_, err = session.Events(context.Background(), "")
	require.ErrorIs(t, err, provider.ErrSessionClosed)

	_, err = session.LatestEventID(context.Background())
	require.ErrorIs(t, err, provider.ErrSessionClosed)

	_, err = session.History(context.Background())
	require.ErrorIs(t, err, provider.ErrSessionClosed)

	require.ErrorIs(t, session.Abort(context.Background()), provider.ErrSessionClosed)

	_, err = session.Diff(context.Background())
	require.ErrorIs(t, err, provider.ErrSessionClosed)

	_, err = session.FileContent(context.Background(), "a.txt")
	require.ErrorIs(t, err, provider.ErrSessionClosed)

	require.NoError(t, session.Close(context.Background()))
}

func TestEventsCursorResume(t *testing.T) {
	f := newFixture(t)
	// Whole-log fixture; the provider skips ≤cursor client-side (the real /api/event is live-only, no after/follow).
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "one"}),
		sseEvent(2, EventTextEnded, fixtureSessionID, map[string]any{"text": "two"}),
		sseEvent(3, EventTextEnded, fixtureSessionID, map[string]any{"text": "three"}),
		sseEvent(4, EventExecutionSucceeded, fixtureSessionID, nil),
	}
	session := startSession(t, f)

	events := collect(t, mustEvents(t, session, "2"))
	require.Equal(t, "", f.eventAfter, "the live bus takes no after parameter")
	require.Equal(t, []string{"3", "4"}, eventIDs(events), "frames at or below the cursor are skipped client-side")
	require.Equal(t, "three", events[0].Text)
}

func TestLatestEventIDReadsSyncedMarker(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		`{"type":"log.synced","aggregateID":"` + fixtureSessionID + `","seq":42}`,
	}
	session := startSession(t, f)

	id, err := session.LatestEventID(context.Background())
	require.NoError(t, err)
	require.Equal(t, "42", id)
	// The real server's Event.Seq is an Effect Schema.Int (JS safe-integer
	// domain): math.MaxInt64 is rejected with "Expected an integer". Pin the
	// safe-integer ceiling instead.
	require.Equal(t, "9007199254740991", f.logAfter, "must ask after 2^53-1 so only the marker is emitted")
	require.Equal(t, "false", f.logFollow)
}

func TestLatestEventIDNoMarker(t *testing.T) {
	f := newFixture(t)
	session := startSession(t, f)

	id, err := session.LatestEventID(context.Background())
	require.NoError(t, err)
	require.Equal(t, "", id, "an empty session has no durable cursor yet")
}

// Not-found maps to ErrSessionGone; other non-2xx are errors.
func TestWaitIdle(t *testing.T) {
	t.Run("returns when the agent loop is idle", func(t *testing.T) {
		f := newFixture(t)
		session := startSession(t, f)
		require.NoError(t, session.WaitIdle(context.Background()))
	})
	t.Run("session gone", func(t *testing.T) {
		f := newFixture(t)
		f.waitStatus = http.StatusNotFound
		session := startSession(t, f)
		err := session.WaitIdle(context.Background())
		require.ErrorIs(t, err, provider.ErrSessionGone)
	})
	t.Run("other errors surface", func(t *testing.T) {
		f := newFixture(t)
		f.waitStatus = http.StatusInternalServerError
		session := startSession(t, f)
		err := session.WaitIdle(context.Background())
		require.Error(t, err)
		require.Contains(t, err.Error(), "wait for idle")
	})
	t.Run("cancellation surfaces", func(t *testing.T) {
		f := newFixture(t)
		f.waitHold = true
		session := startSession(t, f)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		err := session.WaitIdle(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded, "a busy session must block until the caller's budget expires")
	})
}

func TestLatestEventIDHTTPError(t *testing.T) {
	f := newFixture(t)
	f.logStatus = http.StatusInternalServerError
	session := startSession(t, f)

	_, err := session.LatestEventID(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "latest event id")
}

func TestEventsFilteredToSession(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "mine"}),
		sseEvent(2, EventTextEnded, "ses_other", map[string]any{"text": "theirs"}),
		sseEvent(3, EventToolFailed, fixtureSessionID, map[string]any{
			"id": "call_2", "error": map[string]any{"type": "ToolError", "message": "boom"},
		}),
		sseEvent(4, EventExecutionSucceeded, "ses_other", nil),
	}
	session := startSession(t, f)

	events := collect(t, mustEvents(t, session, ""))
	require.Equal(t, []string{"1", "3"}, eventIDs(events))
	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, provider.EventToolResult, events[1].Kind)
	require.Equal(t, "boom", events[1].Text)
	require.Equal(t, "call_2", events[1].CallID)
}

// A completed reasoning part maps to the thinking event kind; it is durable,
// so it participates in the cursor like every other transcripted event.
func TestEventsReasoningEnded(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventReasoningEnded, fixtureSessionID, map[string]any{
			"text": "let me think", "assistantMessageID": "msg_1", "ordinal": 0,
		}),
		sseEvent(2, EventExecutionSucceeded, fixtureSessionID, nil),
	}
	session := startSession(t, f)

	events := collect(t, mustEvents(t, session, ""))
	require.Equal(t, []string{"1", "2"}, eventIDs(events))
	require.Equal(t, provider.EventThinking, events[0].Kind)
	require.Equal(t, "let me think", events[0].Text)
}

func TestEventsHTTPError(t *testing.T) {
	f := newFixture(t)
	f.logStatus = http.StatusServiceUnavailable
	session := startSession(t, f)

	ch, err := session.Events(context.Background(), "")
	require.Nil(t, ch)
	require.Error(t, err)
	require.Contains(t, err.Error(), "HTTP 503")
	require.Less(t, len(err.Error()), 700, "error body must be bounded")
}

func TestEventsInvalidCursor(t *testing.T) {
	f := newFixture(t)
	session := startSession(t, f)

	_, err := session.Events(context.Background(), "evt_1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "cursor")
}

func TestReadEventsJoinsMultilineData(t *testing.T) {
	session := &session{id: fixtureSessionID}
	// Split one envelope across several data: lines at a safe JSON boundary.
	// Building it from sseEvent keeps the event type as a constant.
	payload := sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "joined"})
	frames := ": heartbeat\n" + "data: " + strings.ReplaceAll(payload, `,"`, ",\ndata: \"") + "\n\n"

	ch := make(chan provider.Event)
	go func() {
		defer close(ch)
		session.readEvents(context.Background(), strings.NewReader(frames), 0, false, ch)
	}()

	events := collect(t, ch)
	require.Len(t, events, 1)
	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, "joined", events[0].Text)
	require.Equal(t, "1", events[0].ID)
}

func TestEventsMalformedPayloadEmitsError(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "ok"}),
		`{"id":`,
	}
	session := startSession(t, f)

	events := collect(t, mustEvents(t, session, ""))
	require.Len(t, events, 2)
	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, provider.EventError, events[1].Kind)
	require.Contains(t, events[1].Text, "invalid event payload")
	require.Equal(t, "1", events[1].ID, "error must carry the last valid cursor")
}

func TestEventsMalformedPayloadUsesSinceID(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{`not json`}
	session := startSession(t, f)

	events := collect(t, mustEvents(t, session, "7"))
	require.Len(t, events, 1)
	require.Equal(t, provider.EventError, events[0].Kind)
	require.Contains(t, events[0].Text, "invalid event payload")
	require.Equal(t, "7", events[0].ID, "error must carry the requested cursor")
}

// A known event type whose data shape changed must surface as an EventError
// and stop the stream: silently skipping it would complete the run with
// truncated transcript output and no failure.
func TestEventsMalformedKnownDataEmitsError(t *testing.T) {
	f := newFixture(t)
	// The data still carries sessionID (so it reaches mapping) but "text" is
	// not a string, so the typed unmarshal fails.
	malformed := fmt.Sprintf(
		`{"id":"evt_9","created":1760000000009,"type":%q,"durable":{"aggregateID":%q,"seq":9,"version":1},"data":{"sessionID":%q,"text":123}}`,
		EventTextEnded, fixtureSessionID, fixtureSessionID)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "kept"}),
		malformed,
	}
	session := startSession(t, f)

	events := collect(t, mustEvents(t, session, ""))
	require.Len(t, events, 2)
	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, provider.EventError, events[1].Kind)
	require.Contains(t, events[1].Text, "invalid")
	require.Contains(t, events[1].Text, EventTextEnded)
	require.Contains(t, events[1].Text, "cannot unmarshal")
	// The malformed event's durable seq parsed, so it is the last observed
	// cursor: a reconnect resumes after the poison event instead of looping.
	require.Equal(t, "9", events[1].ID)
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
	session := &session{id: fixtureSessionID}
	ch := make(chan provider.Event)
	payload := []byte("data: " + sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "partial"}) + "\n\n")
	go func() {
		defer close(ch)
		session.readEvents(context.Background(), &failingReader{data: payload}, 0, false, ch)
	}()

	events := collect(t, ch)
	require.Len(t, events, 2)
	require.Equal(t, provider.EventMessagePart, events[0].Kind)
	require.Equal(t, provider.EventError, events[1].Kind)
	require.Contains(t, events[1].Text, "boom")
	require.Equal(t, "1", events[1].ID, "error must carry the last valid cursor")
}

func TestEventsCancelClosesChannel(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "first"}),
	}
	f.logHold = true
	session := startSession(t, f)

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := session.Events(ctx, "")
	require.NoError(t, err)

	select {
	case event := <-ch:
		require.Equal(t, "first", event.Text)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first event")
	}

	cancel()
	select {
	case _, ok := <-ch:
		require.False(t, ok, "channel must close on cancel")
	case <-time.After(3 * time.Second):
		t.Fatal("channel did not close after context cancellation")
	}
}

// TestEventsCloseUnblocksIdleStream pins that Close cancels the underlying
// HTTP request, not just the stream context: a reader parked in Scanner.Scan
// on a quiet follow=true connection must unblock promptly when the session is
// closed, instead of living until the caller's context expires.
func TestEventsCloseUnblocksIdleStream(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "first"}),
	}
	f.logHold = true
	session := startSession(t, f)

	ch := mustEvents(t, session, "")
	select {
	case event := <-ch:
		require.Equal(t, "first", event.Text)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first event")
	}

	require.NoError(t, session.Close(context.Background()))
	select {
	case _, ok := <-ch:
		require.False(t, ok, "channel must close once Close unblocks the idle stream")
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not unblock the idle SSE reader")
	}
}

// Close must cancel every live stream: a second Events call used to overwrite
// the first stream's cancel func, stranding its reader and connection until
// the caller's context expired.
func TestEventsCloseCancelsAllStreams(t *testing.T) {
	f := newFixture(t)
	f.logEvents = []string{
		sseEvent(1, EventTextEnded, fixtureSessionID, map[string]any{"text": "first"}),
	}
	f.logHold = true
	session := startSession(t, f)

	type stream struct {
		name string
		ch   <-chan provider.Event
	}
	var streams []stream
	for _, name := range []string{"first", "second"} {
		ch := mustEvents(t, session, "")
		select {
		case event := <-ch:
			require.Equal(t, "first", event.Text)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for the first event on the %s stream", name)
		}
		streams = append(streams, stream{name: name, ch: ch})
	}

	require.NoError(t, session.Close(context.Background()))
	for _, stream := range streams {
		select {
		case _, ok := <-stream.ch:
			require.False(t, ok, "%s stream must close once Close cancels every stream", stream.name)
		case <-time.After(3 * time.Second):
			t.Fatalf("Close did not cancel the %s stream", stream.name)
		}
	}
}

func TestAbortError(t *testing.T) {
	f := newFixture(t)
	f.interruptStatus = http.StatusInternalServerError
	session := startSession(t, f)

	err := session.Abort(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "HTTP 500")
	require.Less(t, len(err.Error()), 700, "error body must be bounded")
}

// A discard-only call (out == nil) must not drain an oversized body unbounded.
func TestAbortBoundsResponseDrain(t *testing.T) {
	f := newFixture(t)
	f.interruptBody = bytes.Repeat([]byte("x"), 20<<20)
	session := startSession(t, f)

	done := make(chan error, 1)
	go func() { done <- session.Abort(context.Background()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Abort hung draining an oversized response body")
	}
}

// Decode path (out != nil): an over-cap body truncates input and must fail cleanly, not hang.
func TestHistoryBoundsDecodedResponse(t *testing.T) {
	f := newFixture(t)
	f.historyBody = []byte(`{"data":[{"id":"msg_1","type":"user","text":"` +
		strings.Repeat("x", 20<<20) + `","time":{"created":1}}]}`)
	session := startSession(t, f)

	done := make(chan error, 1)
	go func() {
		_, err := session.History(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		require.Error(t, err, "an over-limit body must fail the decode, not pass silently")
	case <-time.After(5 * time.Second):
		t.Fatal("History hung reading an oversized response body")
	}
}

func TestDiff(t *testing.T) {
	f := newFixture(t)
	f.diffPatches = []string{
		"--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-old\n+new",
		"--- a/b.txt\n+++ b/b.txt\n@@ -1 +1 @@\n-before\n+after",
	}
	session := startSession(t, f)

	diff, err := session.Diff(context.Background())
	require.NoError(t, err)
	require.Equal(t, strings.Join(f.diffPatches, "\n"), string(diff))
}

func TestDiffEmpty(t *testing.T) {
	f := newFixture(t)
	session := startSession(t, f)

	diff, err := session.Diff(context.Background())
	require.NoError(t, err)
	require.Empty(t, diff)
}

func TestFileContent(t *testing.T) {
	f := newFixture(t)
	f.fileBody = []byte{0x00, 0x01, 'h', 'i'}
	session := startSession(t, f)

	content, err := session.FileContent(context.Background(), "dir/a b.txt")
	require.NoError(t, err)
	require.Equal(t, f.fileBody, content)
	require.Equal(t, "dir/a b.txt", f.filePath)
	require.Equal(t, fixtureWorkdir, f.fileQuery.Get("location[directory]"))
}

func TestFileContentTrimsLeadingSlash(t *testing.T) {
	f := newFixture(t)
	f.fileBody = []byte("data")
	session := startSession(t, f)

	_, err := session.FileContent(context.Background(), "/dir/file.txt")
	require.NoError(t, err)
	require.Equal(t, "dir/file.txt", f.filePath)
}

func TestWriteFile(t *testing.T) {
	f := newFixture(t)
	session := startSession(t, f)

	require.NoError(t, session.WriteFile(context.Background(), ".multica/skills/review/SKILL.md", []byte("body")))
	require.Equal(t, ".multica/skills/review/SKILL.md", f.writePath)
	require.Equal(t, fixtureWorkdir, f.writeLocation)
	require.Equal(t, []byte("body"), f.writeData)
}

func TestWriteFileTrimsLeadingSlash(t *testing.T) {
	f := newFixture(t)
	session := startSession(t, f)

	require.NoError(t, session.WriteFile(context.Background(), "/opencode.json", []byte("{}")))
	require.Equal(t, "opencode.json", f.writePath)
}

func TestFileContentBoundsBodyRead(t *testing.T) {
	f := newFixture(t)
	f.fileBody = bytes.Repeat([]byte("x"), maxFileContentBytes+4096)
	session := startSession(t, f)

	content, err := session.FileContent(context.Background(), "big.bin")
	require.NoError(t, err)
	require.Len(t, content, maxFileContentBytes)
}

func TestMapEventPermission(t *testing.T) {
	payload, err := json.Marshal(map[string]any{
		"id":      "evt_per",
		"created": 1760000000000,
		"type":    EventPermissionAsked,
		"data": map[string]any{
			"sessionID": fixtureSessionID,
			"action":    "bash",
			"resources": []string{"rm -rf build", "make"},
		},
	})
	require.NoError(t, err)

	event, ok := mapParsedEvent(t, EventPermissionAsked, payload)
	require.True(t, ok)
	require.Equal(t, "evt_per", event.ID)
	require.Equal(t, provider.EventPermission, event.Kind)
	require.Equal(t, "bash rm -rf build, make", event.Text)
}

func TestMapEventTerminalErrors(t *testing.T) {
	failed := mapEventPayload(t, EventExecutionFailed, map[string]any{
		"error": map[string]any{"type": "APIError", "message": "model exploded"},
	})
	event, ok := mapParsedEvent(t, EventExecutionFailed, failed)
	require.True(t, ok)
	require.Equal(t, provider.EventError, event.Kind)
	require.Equal(t, "model exploded", event.Text)

	interrupted := mapEventPayload(t, EventExecutionInterrupted, map[string]any{"reason": "user"})
	event, ok = mapParsedEvent(t, EventExecutionInterrupted, interrupted)
	require.True(t, ok)
	require.Equal(t, provider.EventError, event.Kind)
	require.True(t, event.Cancelled)
	require.Equal(t, "user", event.Text)
}

func TestMapEventToolSuccessFallsBackToJSON(t *testing.T) {
	payload := mapEventPayload(t, EventToolSuccess, map[string]any{
		"id":      "call_1",
		"content": []map[string]any{{"type": "file", "uri": "file://a.txt", "mime": "text/plain"}},
	})
	event, ok := mapParsedEvent(t, EventToolSuccess, payload)
	require.True(t, ok)
	require.Equal(t, provider.EventToolResult, event.Kind)
	require.Contains(t, event.Text, `"type":"file"`)
	require.Contains(t, event.Text, "file://a.txt")
}

func TestMapEventToolSuccessFiles(t *testing.T) {
	payload := mapEventPayload(t, EventToolSuccess, map[string]any{
		"id": "call_1",
		"content": []map[string]any{
			{"type": "text", "text": "wrote 2 files"},
			{"type": "file", "uri": "/workspace/out.png", "mime": "image/png", "name": "out.png"},
			{"type": "file", "uri": "/workspace/data.csv", "mime": "text/csv"},
		},
	})
	event, ok := mapParsedEvent(t, EventToolSuccess, payload)
	require.True(t, ok)
	require.Equal(t, provider.EventToolResult, event.Kind)
	require.Equal(t, "wrote 2 files", event.Text)
	require.Equal(t, []provider.FileRef{
		{URI: "/workspace/out.png", MIME: "image/png", Name: "out.png"},
		{URI: "/workspace/data.csv", MIME: "text/csv"},
	}, event.Files)

	textOnly := mapEventPayload(t, EventToolSuccess, map[string]any{
		"id":      "call_2",
		"content": []map[string]any{{"type": "text", "text": "no files"}},
	})
	event, ok = mapParsedEvent(t, EventToolSuccess, textOnly)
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

// mapParsedEvent runs one payload through the live path: parseEnvelope plus
// mapEnvelope, the pair the stream reader uses.
func mapParsedEvent(t *testing.T, sseType string, payload []byte) (provider.Event, bool) {
	t.Helper()
	envelope, err := parseEnvelope(payload)
	require.NoError(t, err)
	event, ok, mapErr := mapEnvelope(sseType, envelope)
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
		"session.step.started",
		"session.retry.scheduled",
		EventLogSynced,
		"session.text.delta",
	} {
		payload, err := json.Marshal(map[string]any{
			"type": eventType,
			"data": map[string]any{"sessionID": fixtureSessionID},
		})
		require.NoError(t, err)
		_, ok := mapParsedEvent(t, eventType, payload)
		require.False(t, ok, "type %q must not map", eventType)
	}
}

// A known type with unreadable data must map to an error (not silently skip)
// so the stream stops instead of dropping transcript text.
func TestMapEventKnownTypeMalformedData(t *testing.T) {
	payload := mapEventPayload(t, EventTextEnded, map[string]any{"text": 123})
	envelope, err := parseEnvelope(payload)
	require.NoError(t, err)

	event, ok, mapErr := mapEnvelope(EventTextEnded, envelope)
	require.False(t, ok)
	require.Error(t, mapErr)
	require.Equal(t, provider.Event{}, event)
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

// TestEventNamesAreConstants pins the V2 event strings and enforces the Global
// Constraint that event names appear only as constants in events.go. The
// expected strings live in testdata so this test file (which is walked) does
// not itself contain event-name literals.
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
	// Tests run in internal/provider/opencode; ../.. is the internal tree.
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
