// Package agentserver implements the agentapi protocol on top of a Harness,
// owning session persistence, event IDs, turn lifecycle and file access so a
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
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

const (
	maxJSONBodyBytes = 4 << 20
	maxFileBytes     = 32 << 20
	waitTimeout      = 25 * time.Second
)

// Config locates a server's state and the task image layout.
type Config struct {
	// Root holds one directory per session.
	Root string
	// Workdir is every session's working directory.
	Workdir string
	// ImageSkills is the image's skill directory, listed after a session's
	// own skills so those win a name collision.
	ImageSkills string
	Password    string
}

// Server serves the agentapi protocol.
type Server struct {
	harness Harness
	cfg     Config
	logger  *slog.Logger

	mu       sync.Mutex
	sessions map[string]*session
	closing  bool
	turns    sync.WaitGroup
}

// New loads the sessions persisted under cfg.Root.
func New(harness Harness, cfg Config, logger *slog.Logger) (*Server, error) {
	if cfg.Password == "" {
		return nil, errors.New("agentserver: a password is required")
	}
	if !filepath.IsAbs(cfg.Workdir) {
		return nil, errors.New("agentserver: the workdir must be an absolute path")
	}
	cfg.Workdir = filepath.Clean(cfg.Workdir)
	sessions, err := loadSessions(cfg.Root, logger)
	if err != nil {
		return nil, fmt.Errorf("agentserver: %w", err)
	}
	return &Server{harness: harness, cfg: cfg, logger: logger, sessions: sessions}, nil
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
	mux.HandleFunc("GET /v1/sessions/{id}/events", s.auth(s.withSession(s.events)))
	mux.HandleFunc("GET /v1/sessions/{id}/events/latest", s.auth(s.withSession(s.latestEvent)))
	mux.HandleFunc("PUT /v1/sessions/{id}/config", s.auth(s.withSession(s.configure)))
	mux.HandleFunc("PUT /v1/sessions/{id}/workspace", s.auth(s.withSession(s.workspace)))
	mux.HandleFunc("DELETE /v1/sessions/{id}/skills", s.auth(s.withSession(s.deleteSkills)))
	mux.HandleFunc("PUT /v1/sessions/{id}/skills/{name}/{path...}", s.auth(s.withSession(s.writeSkillFile)))
	mux.HandleFunc("GET /v1/sessions/{id}/files/{path...}", s.auth(s.withSession(s.readFile)))
	mux.HandleFunc("PUT /v1/sessions/{id}/files/{path...}", s.auth(s.withSession(s.writeFile)))
	return mux
}

// Shutdown cancels running turns, waits for their terminal events, then closes
// the harness if it is an io.Closer.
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
		if !ok || subtle.ConstantTimeCompare([]byte(password), []byte(s.cfg.Password)) != 1 {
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
	if !decode(w, http.MaxBytesReader(w, r.Body, maxJSONBodyBytes), &req) {
		return
	}
	meta := sessionMeta{Session: agentapi.Session{
		ID:      newSessionID(),
		Workdir: s.cfg.Workdir,
		Agent:   req.Agent,
	}}
	sess, err := createSession(s.cfg.Root, meta)
	if err != nil {
		s.fail(w, "create session", err)
		return
	}
	s.mu.Lock()
	// A new session supersedes the others; a resumed one gets its skills
	// written again before its next turn.
	for _, other := range s.sessions {
		other.mu.Lock()
		if !other.meta.Busy {
			if err := os.RemoveAll(other.skillsDir()); err != nil {
				s.logger.Warn("remove superseded session skills", "session", other.meta.ID, "error", err)
			}
		}
		other.mu.Unlock()
	}
	s.sessions[meta.ID] = sess
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, meta.Session)
}

func (s *Server) getSession(w http.ResponseWriter, _ *http.Request, sess *session) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	writeJSON(w, http.StatusOK, sess.meta.Session)
}

// promptID bounds the client-chosen prompt ID, which session.json stores.
var promptID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)

func (s *Server) prompt(w http.ResponseWriter, r *http.Request, sess *session) {
	var req agentapi.PromptRequest
	if !decode(w, http.MaxBytesReader(w, r.Body, maxJSONBodyBytes), &req) {
		return
	}
	if !promptID.MatchString(req.ID) {
		http.Error(w, "prompt id must match "+promptID.String(), http.StatusBadRequest)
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
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.meta.Turn != nil && sess.meta.Turn.PromptID == req.ID {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	switch {
	case s.closing:
		http.Error(w, "the agent server is shutting down", http.StatusServiceUnavailable)
		return
	case sess.meta.Busy:
		http.Error(w, "a turn is already running", http.StatusConflict)
		return
	case sess.meta.Config.Endpoint == nil:
		http.Error(w, "the session has no run config yet", http.StatusConflict)
		return
	}
	previous := sess.meta
	sess.meta.Busy = true
	sess.meta.TurnStart = len(sess.events)
	sess.meta.Turn = &agentapi.Turn{PromptID: req.ID, Running: true}
	if err := sess.saveMeta(); err != nil {
		sess.meta = previous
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
		Agent:     sess.meta.Agent,
		Workdir:   sess.meta.Workdir,
		Config:    sess.meta.Config,
		SkillDirs: s.skillDirs(sess),
	}
	s.turns.Go(func() { s.runTurn(ctx, cancel, sess, turn) })
	w.WriteHeader(http.StatusAccepted)
}

// runTurn guarantees exactly one terminal event, which becomes the turn's End.
func (s *Server) runTurn(ctx context.Context, cancel func(), sess *session, t Turn) {
	defer cancel()
	t.SkillsRevision = sess.skillsRevision()
	// The answer is the last text segment: a tool call ends a segment, and a
	// harness turn_end text replaces it. An empty turn_end carries it.
	var answer string
	newSegment := false
	// The terminal event is held until Run returns and published together
	// with the turn's end, so a client that sees it can start the next turn.
	var pending *agentapi.Event
	var persistErr error
	emit := func(e agentapi.Event) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		// After a lost event only an error may end the turn.
		if pending != nil || persistErr != nil && e.Kind != agentapi.EventError {
			return
		}
		if e.Kind == agentapi.EventTurnEnd {
			if e.Text != "" {
				answer = e.Text
			}
			e.Text = answer
		}
		if e.Terminal() {
			pending = &e
			return
		}
		published, err := sess.appendEvent(e)
		if err != nil {
			// An unpublished event leaves a gap in the turn, so it fails it.
			s.logger.Error("persist event", "session", t.SessionID, "error", err)
			if persistErr == nil {
				persistErr = err
				cancel()
			}
			return
		}
		switch {
		case published.Kind == agentapi.EventToolCall:
			newSegment = true
		case published.Kind == agentapi.EventMessagePart && published.Text != "":
			if newSegment {
				answer, newSegment = "", false
			}
			if answer != "" {
				answer += "\n"
			}
			answer += published.Text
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
	end, err := sess.appendEvent(*pending)
	if err != nil {
		// Even the terminal event could not be logged; session.json may still hold the outcome.
		s.logger.Error("persist event", "session", t.SessionID, "error", err)
		end = agentapi.Event{Kind: agentapi.EventError, Time: time.Now().UTC(), Text: "the agent server could not persist the turn's terminal event"}
	}
	if state != "" {
		sess.meta.State = state
	}
	sess.endTurn(&end)
	sess.cancel = nil
	if err := sess.saveMeta(); err != nil {
		s.logger.Error("persist session", "session", t.SessionID, "error", err)
	}
	sess.notify()
}

func (s *Server) configure(w http.ResponseWriter, r *http.Request, sess *session) {
	var cfg agentapi.RunConfig
	if !decode(w, http.MaxBytesReader(w, r.Body, maxJSONBodyBytes), &cfg) {
		return
	}
	if err := cfg.Validate(); err != nil {
		http.Error(w, "configure: "+err.Error(), http.StatusUnprocessableEntity)
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.meta.Busy {
		http.Error(w, "a turn is running", http.StatusConflict)
		return
	}
	if err := s.harness.Check(cfg); err != nil {
		s.logger.Error("configure", "session", sess.meta.ID, "error", err)
		http.Error(w, "configure: "+err.Error(), http.StatusUnprocessableEntity)
		return
	}
	previous := sess.meta.Config
	sess.meta.Config = cfg
	if err := sess.saveMeta(); err != nil {
		sess.meta.Config = previous
		s.fail(w, "configure", err)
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

func (s *Server) latestEvent(w http.ResponseWriter, _ *http.Request, sess *session) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	var latest agentapi.LatestEventResponse
	if n := len(sess.events); n > 0 {
		latest.ID = sess.events[n-1].ID
	}
	writeJSON(w, http.StatusOK, latest)
}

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

	ticker := time.NewTicker(agentapi.StreamKeepalive)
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
	s.storeFile(w, r, path)
}

// storeFile writes the request body to path.
func (s *Server) storeFile(w http.ResponseWriter, r *http.Request, path string) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxFileBytes))
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, "file too large", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := writeFileAtomic(path, data); err != nil {
		s.fail(w, "write file", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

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

func writeFileAtomic(path string, data []byte) error {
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
