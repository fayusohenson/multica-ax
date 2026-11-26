// Package agentserver implements the agentapi protocol on top of a Harness,
// the part that knows how to run one turn of a specific agent CLI. It owns
// session persistence, event IDs, turn lifecycle and file access, so a
// harness stays small.
package agentserver

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// Turn is one prompt to run.
type Turn struct {
	SessionID string
	// State is what the harness returned for the previous turn; empty on the
	// first turn of a session.
	State   string
	Prompt  string
	Model   string
	Agent   string
	Workdir string
}

// Harness runs turns of one agent CLI.
type Harness interface {
	// Configure writes cfg into the harness's native configuration for
	// sessions in workdir. It is called between turns.
	Configure(ctx context.Context, workdir string, cfg agentapi.RunConfig) error
	// Run executes t, emitting events as they happen, and returns the state
	// to pass to the next turn. It must return promptly once ctx is
	// cancelled. The server adds the terminal event when Run emits none.
	Run(ctx context.Context, t Turn, emit func(agentapi.Event)) (state string, err error)
}

const (
	maxPromptBytes = 4 << 20
	maxFileBytes   = 32 << 20
	heartbeat      = 15 * time.Second
	waitTimeout    = 25 * time.Second
)

// Server serves the agentapi protocol.
type Server struct {
	harness  Harness
	root     string
	password string
	logger   *slog.Logger

	mu       sync.Mutex
	sessions map[string]*session
	closing  bool
	turns    sync.WaitGroup
}

// New loads the sessions persisted under root and returns a server for them.
func New(harness Harness, root, password string, logger *slog.Logger) (*Server, error) {
	if password == "" {
		return nil, errors.New("agentserver: a password is required")
	}
	sessions, err := loadSessions(root, logger)
	if err != nil {
		return nil, fmt.Errorf("agentserver: %w", err)
	}
	return &Server{harness: harness, root: root, password: password, logger: logger, sessions: sessions}, nil
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /v1/sessions", s.auth(s.createSession))
	mux.HandleFunc("GET /v1/sessions/{id}", s.auth(s.withSession(s.getSession)))
	mux.HandleFunc("POST /v1/sessions/{id}/prompt", s.auth(s.withSession(s.prompt)))
	mux.HandleFunc("POST /v1/sessions/{id}/abort", s.auth(s.withSession(s.abort)))
	mux.HandleFunc("POST /v1/sessions/{id}/wait", s.auth(s.withSession(s.wait)))
	mux.HandleFunc("GET /v1/sessions/{id}/messages", s.auth(s.withSession(s.messages)))
	mux.HandleFunc("GET /v1/sessions/{id}/events", s.auth(s.withSession(s.events)))
	mux.HandleFunc("GET /v1/sessions/{id}/events/latest", s.auth(s.withSession(s.latestEvent)))
	mux.HandleFunc("PUT /v1/sessions/{id}/config", s.auth(s.withSession(s.configure)))
	mux.HandleFunc("GET /v1/sessions/{id}/files/{path...}", s.auth(s.withSession(s.readFile)))
	mux.HandleFunc("PUT /v1/sessions/{id}/files/{path...}", s.auth(s.withSession(s.writeFile)))
	return mux
}

// Shutdown refuses new turns, cancels running ones, waits for them to record
// their terminal events, and then closes the harness if it is an io.Closer.
func (s *Server) Shutdown() {
	s.mu.Lock()
	s.closing = true
	for _, sess := range s.sessions {
		sess.mu.Lock()
		if sess.cancel != nil {
			sess.cancel()
		}
		sess.mu.Unlock()
	}
	s.mu.Unlock()
	s.turns.Wait()
	if c, ok := s.harness.(io.Closer); ok {
		if err := c.Close(); err != nil {
			s.logger.Error("close harness", "error", err)
		}
	}
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, password, ok := r.BasicAuth()
		if !ok || subtle.ConstantTimeCompare([]byte(password), []byte(s.password)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="agent-server"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (s *Server) withSession(next func(http.ResponseWriter, *http.Request, *session)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		sess, ok := s.sessions[r.PathValue("id")]
		s.mu.Unlock()
		if !ok {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		next(w, r, sess)
	}
}

func (s *Server) createSession(w http.ResponseWriter, r *http.Request) {
	var req agentapi.CreateSessionRequest
	if !decode(w, r.Body, &req) {
		return
	}
	if !filepath.IsAbs(req.Workdir) {
		http.Error(w, "workdir must be an absolute path", http.StatusBadRequest)
		return
	}
	meta := sessionMeta{Session: agentapi.Session{
		ID:      newSessionID(),
		Workdir: filepath.Clean(req.Workdir),
		Model:   req.Model,
		Agent:   req.Agent,
	}}
	sess, err := createSession(s.root, meta)
	if err != nil {
		s.fail(w, "create session", err)
		return
	}
	s.mu.Lock()
	s.sessions[meta.ID] = sess
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, meta.Session)
}

func (s *Server) getSession(w http.ResponseWriter, _ *http.Request, sess *session) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	writeJSON(w, http.StatusOK, sess.meta.Session)
}

func (s *Server) prompt(w http.ResponseWriter, r *http.Request, sess *session) {
	var req agentapi.PromptRequest
	if !decode(w, http.MaxBytesReader(w, r.Body, maxPromptBytes), &req) {
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		http.Error(w, "prompt text is required", http.StatusBadRequest)
		return
	}

	// s.mu is taken before sess.mu here as in Shutdown, so a prompt can never
	// start a turn once Shutdown has begun waiting for them.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		http.Error(w, "the agent server is shutting down", http.StatusServiceUnavailable)
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.meta.Busy {
		http.Error(w, "a turn is already running", http.StatusConflict)
		return
	}
	msg, err := sess.appendMessage("user", req.Text)
	if err != nil {
		s.fail(w, "record prompt", err)
		return
	}
	sess.meta.Busy = true
	sess.meta.TurnStart = len(sess.events)
	if err := sess.saveMeta(); err != nil {
		sess.meta.Busy = false
		s.fail(w, "record prompt", err)
		return
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	sess.cancel = cancel
	sess.aborted = false
	sess.notify()
	turn := Turn{
		SessionID: sess.meta.ID,
		State:     sess.meta.State,
		Prompt:    req.Text,
		Model:     sess.meta.Model,
		Agent:     sess.meta.Agent,
		Workdir:   sess.meta.Workdir,
	}
	s.turns.Go(func() { s.runTurn(ctx, cancel, sess, turn) })
	writeJSON(w, http.StatusAccepted, agentapi.PromptResponse{MessageID: msg.ID})
}

// runTurn drives one harness turn and guarantees exactly one terminal event.
func (s *Server) runTurn(ctx context.Context, cancel func(), sess *session, t Turn) {
	defer cancel()
	// The answer is the last text segment: a tool call ends a segment, and a
	// harness turn_end text replaces it. An empty turn_end carries it.
	var answer string
	newSegment := false
	terminated := false
	var persistErr error
	emit := func(e agentapi.Event) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if terminated || persistErr != nil && !e.Terminal() {
			return
		}
		if e.Kind == agentapi.EventTurnEnd {
			if e.Text != "" {
				answer = e.Text
			}
			e.Text = answer
		}
		if err := sess.appendEvent(e); err != nil {
			// An unpublished event leaves a gap in the turn, so it fails it.
			s.logger.Error("persist event", "session", t.SessionID, "error", err)
			if persistErr == nil {
				persistErr = err
				cancel()
			}
			return
		}
		terminated = e.Terminal()
		switch {
		case e.Kind == agentapi.EventToolCall:
			newSegment = true
		case e.Kind == agentapi.EventMessagePart && e.Text != "":
			if newSegment {
				answer, newSegment = "", false
			}
			if answer != "" {
				answer += "\n"
			}
			answer += e.Text
		}
	}

	state, err := s.harness.Run(ctx, t, emit)
	sess.mu.Lock()
	aborted, persistFailed := sess.aborted, persistErr
	sess.mu.Unlock()
	// The harness result decides first: an abort that lands after a clean
	// return must not relabel the completed turn.
	switch {
	case persistFailed != nil:
		emit(agentapi.Event{Kind: agentapi.EventError, Text: "the agent server could not persist the turn's events: " + persistFailed.Error()})
	case err == nil:
		emit(agentapi.Event{Kind: agentapi.EventTurnEnd})
	case ctx.Err() != nil && aborted:
		emit(agentapi.Event{Kind: agentapi.EventError, Text: "the turn was aborted", Cancelled: true})
	case ctx.Err() != nil:
		// Only a bridge abort is a cancellation; a shutdown under a running
		// turn is a failure the bridge must not mistake for one.
		emit(agentapi.Event{Kind: agentapi.EventError, Text: "the agent server shut down during the turn"})
	default:
		emit(agentapi.Event{Kind: agentapi.EventError, Text: err.Error()})
	}

	sess.mu.Lock()
	defer sess.mu.Unlock()
	if state != "" {
		sess.meta.State = state
	}
	if answer != "" {
		if _, err := sess.appendMessage("assistant", answer); err != nil {
			s.logger.Error("persist answer", "session", t.SessionID, "error", err)
		}
	}
	sess.meta.Busy = false
	sess.cancel = nil
	if err := sess.saveMeta(); err != nil {
		s.logger.Error("persist session", "session", t.SessionID, "error", err)
	}
	sess.notify()
}

func (s *Server) configure(w http.ResponseWriter, r *http.Request, sess *session) {
	var cfg agentapi.RunConfig
	if !decode(w, http.MaxBytesReader(w, r.Body, maxPromptBytes), &cfg) {
		return
	}
	if err := cfg.Validate(); err != nil {
		http.Error(w, "configure: "+err.Error(), http.StatusUnprocessableEntity)
		return
	}
	sess.mu.Lock()
	id, busy, workdir := sess.meta.ID, sess.meta.Busy, sess.meta.Workdir
	sess.mu.Unlock()
	if busy {
		http.Error(w, "a turn is running", http.StatusConflict)
		return
	}
	if err := s.harness.Configure(r.Context(), workdir, cfg); err != nil {
		s.logger.Error("configure", "session", id, "error", err)
		http.Error(w, "configure: "+err.Error(), http.StatusUnprocessableEntity)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) abort(w http.ResponseWriter, _ *http.Request, sess *session) {
	sess.mu.Lock()
	if sess.cancel != nil {
		sess.aborted = true
		sess.cancel()
	}
	sess.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) wait(w http.ResponseWriter, r *http.Request, sess *session) {
	timeout := time.NewTimer(waitTimeout)
	defer timeout.Stop()
	for {
		sess.mu.Lock()
		busy, changed := sess.meta.Busy, sess.changed
		sess.mu.Unlock()
		if !busy {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-changed:
		case <-timeout.C:
			http.Error(w, "still busy", http.StatusRequestTimeout)
			return
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) messages(w http.ResponseWriter, _ *http.Request, sess *session) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	writeJSON(w, http.StatusOK, append([]agentapi.Message{}, sess.messages...))
}

func (s *Server) latestEvent(w http.ResponseWriter, _ *http.Request, sess *session) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	var latest agentapi.LatestEventResponse
	if n := len(sess.events); n > 0 {
		latest.ID = sess.events[n-1].ID
	}
	writeJSON(w, http.StatusOK, latest)
}

// events streams events after the `after` cursor, then live ones, as SSE.
func (s *Server) events(w http.ResponseWriter, r *http.Request, sess *session) {
	after := 0
	if raw := r.URL.Query().Get("after"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			http.Error(w, "invalid after cursor", http.StatusBadRequest)
			return
		}
		after = n
	}
	sess.mu.Lock()
	ahead := after > len(sess.events)
	sess.mu.Unlock()
	if ahead {
		// The server lost events the client saw; it must reset its cursor.
		http.Error(w, "after cursor is past the end of the event log", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	for {
		sess.mu.Lock()
		pending := append([]agentapi.Event(nil), sess.events[min(after, len(sess.events)):]...)
		changed := sess.changed
		sess.mu.Unlock()

		for _, e := range pending {
			data, err := json.Marshal(e)
			if err != nil {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", e.ID, data); err != nil {
				return
			}
			after++
		}
		flusher.Flush()

		select {
		case <-changed:
		case <-ticker.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) readFile(w http.ResponseWriter, r *http.Request, sess *session) {
	path, ok := s.resolve(w, r, sess)
	if !ok {
		return
	}
	data, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, fs.ErrPermission):
		http.Error(w, "file not available", http.StatusNotFound)
	case err != nil:
		s.fail(w, "read file", err)
	default:
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(data)
	}
}

func (s *Server) writeFile(w http.ResponseWriter, r *http.Request, sess *session) {
	path, ok := s.resolve(w, r, sess)
	if !ok {
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxFileBytes))
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, "file too large", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := WriteFileAtomic(path, data); err != nil {
		s.fail(w, "write file", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// resolve maps the request path onto the session workdir, refusing escapes.
func (s *Server) resolve(w http.ResponseWriter, r *http.Request, sess *session) (string, bool) {
	sess.mu.Lock()
	workdir := sess.meta.Workdir
	sess.mu.Unlock()
	rel := r.PathValue("path")
	if !filepath.IsLocal(rel) {
		http.Error(w, "path must stay inside the session workdir", http.StatusBadRequest)
		return "", false
	}
	return filepath.Join(workdir, rel), true
}

// WriteFileAtomic replaces path in one rename, so readers never see a torn
// file.
func WriteFileAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".agentserver-*")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(data)
	if err := errors.Join(werr, tmp.Close()); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func (s *Server) fail(w http.ResponseWriter, action string, err error) {
	s.logger.Error(action, "error", err)
	http.Error(w, action+" failed", http.StatusInternalServerError)
}

func decode(w http.ResponseWriter, body io.Reader, v any) bool {
	err := json.NewDecoder(body).Decode(v)
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return false
	}
	if err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
