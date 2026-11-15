// Command fixture-agent is a test-only OpenCode V2 server used by the kind
// integration suite. It implements only the pinned endpoint and event subset:
// session create/get, prompt
// submission with a scripted turn, the durable session log with monotonic
// sequences and log.synced, interrupt, context, diff, and fs read. It never
// calls a model.
//
// It also exposes /egress so the integration suite can exercise the Substrate
// egress gateway from inside an actor, and /healthz for a plain readiness check.
// It is not a production component and is not built into any release image.
package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// primaryPort is the OpenCode contract port. ingressPort is what
	// atenet-router's normal-HTTPS ingress forwards to; it is overridable with
	// FIXTURE_INGRESS_PORT for environments that cannot bind a low port.
	primaryPort        = "0.0.0.0:4096"
	defaultIngressPort = "0.0.0.0:80"
	maxBodyBytes       = 1 << 20
	trustBundle        = "/run/ate/egress-trust-bundle/trust-bundle.pem"
	defaultReply       = "fixture agent completed the task"
	basicAuthUser      = "opencode"
)

// logEvent is one durable session event envelope.
type logEvent struct {
	ID      string    `json:"id"`
	Created int64     `json:"created"`
	Type    string    `json:"type"`
	Durable durable   `json:"durable"`
	Data    eventData `json:"data"`
}

type durable struct {
	AggregateID string `json:"aggregateID"`
	Seq         int64  `json:"seq"`
	Version     int    `json:"version"`
}

type eventData struct {
	SessionID          string `json:"sessionID"`
	AssistantMessageID string `json:"assistantMessageID,omitempty"`
	Ordinal            int    `json:"ordinal,omitempty"`
	Text               string `json:"text,omitempty"`
}

// session is one in-memory OpenCode session. cond guards events and seq.
type session struct {
	id      string
	workdir string

	mu          sync.Mutex
	events      []logEvent
	seq         int64
	notify      chan struct{}
	userText    string
	assistTxt   string
	activeTurns int
}

// fixture holds every session for the process lifetime.
type fixture struct {
	mu       sync.Mutex
	nextID   int
	sessions map[string]*session
	reply    string
	password string
}

// turnDelay (FIXTURE_TURN_DELAY, zero by default) splits the assistant text
// event from the terminal event, giving the integration suite a window to
// interrupt a run mid-stream.
var turnDelay time.Duration

func main() {
	f := &fixture{
		sessions: map[string]*session{},
		reply:    strings.TrimSpace(os.Getenv("FIXTURE_REPLY")),
		password: firstNonEmpty(os.Getenv("OPENCODE_PASSWORD"), os.Getenv("OPENCODE_SERVER_PASSWORD")),
	}
	if f.reply == "" {
		f.reply = defaultReply
	}
	if raw := strings.TrimSpace(os.Getenv("FIXTURE_TURN_DELAY")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			log.Fatalf("invalid FIXTURE_TURN_DELAY %q: %v", raw, err)
		}
		turnDelay = parsed
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/session", f.handleCreateSession)
	mux.HandleFunc("GET /api/session/{id}", f.handleGetSession)
	mux.HandleFunc("POST /api/session/{id}/prompt", f.handlePrompt)
	mux.HandleFunc("POST /api/session/{id}/interrupt", f.handleInterrupt)
	mux.HandleFunc("GET /api/session/{id}/context", f.handleContext)
	mux.HandleFunc("GET /api/session/{id}/diff", f.handleDiff)
	mux.HandleFunc("GET /api/experimental/session/{id}/log", f.handleLog)
	mux.HandleFunc("GET /api/event", f.handleEventBus)
	mux.HandleFunc("POST /api/experimental/session/{id}/wait", f.handleWait)
	mux.HandleFunc("GET /api/fs/read/{path...}", f.handleReadFile)
	mux.HandleFunc("GET /egress", f.handleEgress)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})

	handler := f.withAuth(mux)

	ingressPort := defaultIngressPort
	if v := strings.TrimSpace(os.Getenv("FIXTURE_INGRESS_PORT")); v != "" {
		ingressPort = v
		if !strings.Contains(ingressPort, ":") {
			ingressPort = "0.0.0.0:" + ingressPort
		}
	}

	// The primary listener is the OpenCode contract: if it cannot bind, exit.
	// The ingress listener is only needed for the router path, so a bind failure
	// there is logged without taking the primary API down.
	primaryErr := make(chan error, 1)
	go func() {
		log.Printf("fixture-agent listening on %s", primaryPort)
		if err := serve(primaryPort, handler); err != nil {
			primaryErr <- err
		}
	}()
	go func() {
		log.Printf("fixture-agent listening on %s", ingressPort)
		if err := serve(ingressPort, handler); err != nil {
			log.Printf("fixture-agent ingress listener %s failed: %v", ingressPort, err)
		}
	}()
	log.Fatal(<-primaryErr)
}

func serve(addr string, handler http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	return nil
}

// withAuth enforces the OpenCode Basic-auth contract when a password is set:
// username "opencode", password from OPENCODE_PASSWORD (falling back to the
// legacy OPENCODE_SERVER_PASSWORD). No password configured means auth is off,
// matching the pinned server.
func (f *fixture) withAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || f.password == "" {
			next.ServeHTTP(w, r)
			return
		}
		user, pass, ok := r.BasicAuth()
		if !ok || subtle.ConstantTimeCompare([]byte(user), []byte(basicAuthUser)) != 1 ||
			subtle.ConstantTimeCompare([]byte(pass), []byte(f.password)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="opencode"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (f *fixture) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Location struct {
			Directory string `json:"directory"`
		} `json:"location"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	s := f.newSession(body.Location.Directory)
	writeJSON(w, http.StatusOK, map[string]any{
		"data": map[string]any{
			"id":       s.id,
			"location": map[string]string{"directory": s.workdir},
			"title":    "fixture session",
		},
	})
}

func (f *fixture) handleGetSession(w http.ResponseWriter, r *http.Request) {
	s := f.session(r.PathValue("id"))
	if s == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data": map[string]any{
			"id":       s.id,
			"location": map[string]string{"directory": s.workdir},
		},
	})
}

func (f *fixture) handlePrompt(w http.ResponseWriter, r *http.Request) {
	s := f.session(r.PathValue("id"))
	if s == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	var body struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if strings.TrimSpace(body.Text) == "" {
		writeError(w, http.StatusBadRequest, "text is required")
		return
	}

	s.mu.Lock()
	s.userText = body.Text
	userID := fmt.Sprintf("msg_user_%d", len(s.events)+1)
	s.mu.Unlock()

	// The turn is scripted and asynchronous, matching V2's "admit and schedule"
	// prompt semantics. The stream replays it when it subscribes later.
	go s.runTurn(f.reply)

	writeJSON(w, http.StatusOK, map[string]any{
		"data": map[string]any{
			"id":     userID,
			"type":   "user",
			"text":   body.Text,
			"status": "admitted",
		},
	})
}

func (f *fixture) handleInterrupt(w http.ResponseWriter, r *http.Request) {
	if f.session(r.PathValue("id")) == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"interrupted": false})
}

func (f *fixture) handleContext(w http.ResponseWriter, r *http.Request) {
	s := f.session(r.PathValue("id"))
	if s == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	s.mu.Lock()
	userText, assistant := s.userText, s.assistTxt
	s.mu.Unlock()

	data := []map[string]any{}
	if userText != "" {
		data = append(data, map[string]any{
			"id":   "msg_user_1",
			"type": "user",
			"text": userText,
			"time": map[string]int64{"created": time.Now().UnixMilli()},
		})
	}
	if assistant != "" {
		data = append(data, map[string]any{
			"id":   "msg_assistant_1",
			"type": "assistant",
			"time": map[string]int64{"created": time.Now().UnixMilli()},
			"content": []map[string]string{{
				"type": "text",
				"text": assistant,
			}},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": data})
}

func (f *fixture) handleDiff(w http.ResponseWriter, r *http.Request) {
	if f.session(r.PathValue("id")) == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data": []map[string]any{{
			"file":      "answer.txt",
			"patch":     "--- /dev/null\n+++ b/answer.txt\n@@ -0,0 +1 @@\n+fixture\n",
			"additions": 1,
			"deletions": 0,
			"status":    "added",
		}},
	})
}

func (f *fixture) handleReadFile(w http.ResponseWriter, r *http.Request) {
	workdir := r.URL.Query().Get("location[directory]")
	if workdir == "" {
		workdir = "/workspace"
	}
	path := strings.TrimPrefix(r.PathValue("path"), "/")
	if path == "" || strings.Contains(path, "..") {
		writeError(w, http.StatusBadRequest, "invalid path")
		return
	}
	content, err := os.ReadFile(filepath.Join(workdir, path))
	if err != nil {
		writeError(w, http.StatusNotFound, "file not found")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(content)
}

// handleLog serves the durable session log. `after` is exclusive; when
// follow=true the stream stays open and emits later events.
func (f *fixture) handleLog(w http.ResponseWriter, r *http.Request) {
	s := f.session(r.PathValue("id"))
	if s == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	after := int64(0)
	if raw := r.URL.Query().Get("after"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid after")
			return
		}
		after = n
	}
	follow := r.URL.Query().Get("follow") == "true"

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	sent := after
	writeEvent := func(ev logEvent) error {
		encoded, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", encoded); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	s.mu.Lock()
	events := append([]logEvent(nil), s.events...)
	watermark := s.seq
	s.mu.Unlock()

	for _, ev := range events {
		if ev.Durable.Seq <= sent {
			continue
		}
		if err := writeEvent(ev); err != nil {
			return
		}
		sent = ev.Durable.Seq
	}
	marker := map[string]any{"type": "log.synced", "aggregateID": s.id}
	if watermark > 0 {
		marker["seq"] = watermark
	}
	encoded, _ := json.Marshal(marker)
	if _, err := fmt.Fprintf(w, "data: %s\n\n", encoded); err != nil {
		return
	}
	flusher.Flush()

	if !follow {
		return
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.notify:
			s.mu.Lock()
			pending := append([]logEvent(nil), s.events...)
			s.mu.Unlock()
			for _, ev := range pending {
				if ev.Durable.Seq <= sent {
					continue
				}
				if err := writeEvent(ev); err != nil {
					return
				}
				sent = ev.Durable.Seq
			}
		}
	}
}

// handleEventBus serves the global live event bus (GET /api/event). The
// bridge's provider subscribes here: the real opencode server never persists
// durable events (its CLI does not set events.persist), so the per-session
// durable log is watermark-only and the live bus is the only event source.
// Unlike the real bus this fixture also replays events from `after` — a
// documented test extension that keeps the bridge's cursor-skip logic
// exercised end to end.
func (f *fixture) handleEventBus(w http.ResponseWriter, r *http.Request) {
	after := int64(-1)
	if raw := r.URL.Query().Get("after"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid after")
			return
		}
		after = n
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	writeEvent := func(ev logEvent) error {
		encoded, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", encoded)
		flusher.Flush()
		return nil
	}

	sent := map[string]int64{}
	for _, s := range f.sessionList() {
		s.mu.Lock()
		events := append([]logEvent(nil), s.events...)
		s.mu.Unlock()
		for _, ev := range events {
			if ev.Durable.Seq <= after || ev.Durable.Seq <= sent[s.id] {
				continue
			}
			if err := writeEvent(ev); err != nil {
				return
			}
			sent[s.id] = ev.Durable.Seq
		}
	}

	for {
		select {
		case <-r.Context().Done():
			return
		default:
		}
		time.Sleep(50 * time.Millisecond)
		for _, s := range f.sessionList() {
			s.mu.Lock()
			events := append([]logEvent(nil), s.events...)
			s.mu.Unlock()
			for _, ev := range events {
				if ev.Durable.Seq <= after || ev.Durable.Seq <= sent[s.id] {
					continue
				}
				if err := writeEvent(ev); err != nil {
					return
				}
				sent[s.id] = ev.Durable.Seq
			}
		}
	}
}

// sessionList snapshots the session list for the event bus.
func (f *fixture) sessionList() []*session {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*session, 0, len(f.sessions))
	for _, s := range f.sessions {
		out = append(out, s)
	}
	return out
}

// handleWait serves POST /api/experimental/session/{id}/wait: it blocks while
// a turn is in flight (turnDelay keeps one busy) and returns 204 once idle, so
// the bridge's recovery probes can tell a live turn from a settled one.
func (f *fixture) handleWait(w http.ResponseWriter, r *http.Request) {
	s := f.session(r.PathValue("id"))
	if s == nil {
		writeError(w, http.StatusNotFound, "session not found")
		return
	}
	for {
		s.mu.Lock()
		busy := s.activeTurns > 0
		s.mu.Unlock()
		if !busy {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// handleEgress performs one outbound HTTPS request from inside the actor. The
// actor supplies only a placeholder header value; Substrate's egress gateway
// replaces it with the credential from the referenced Secret.
func (f *fixture) handleEgress(w http.ResponseWriter, r *http.Request) {
	target := r.URL.Query().Get("url")
	if target == "" {
		writeError(w, http.StatusBadRequest, "url is required")
		return
	}
	header := r.URL.Query().Get("header")
	if header == "" {
		header = "X-Egress-Test"
	}
	needle := r.URL.Query().Get("needle")

	hc, err := egressClient()
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid url"})
		return
	}
	req.Header.Set(header, "fixture-placeholder")

	resp, err := hc.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))

	leaked := false
	if needle != "" {
		leaked = valueSeenByActor(needle)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  resp.StatusCode,
		"body":    string(body),
		"headers": resp.Header,
		"leaked":  leaked,
	})
}

// egressClient trusts the egress gateway CA bundle mounted into the actor plus
// the system roots.
func egressClient() (*http.Client, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if pemBytes, err := os.ReadFile(trustBundle); err == nil {
		if !roots.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("trust bundle %s contains no certificates", trustBundle)
		}
	}
	return &http.Client{
		Timeout: 20 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		},
	}, nil
}

// valueSeenByActor reports whether needle appears in the actor's environment or
// in any regular file under /workspace. It never returns the values it scanned.
func valueSeenByActor(needle string) bool {
	for _, kv := range os.Environ() {
		if strings.Contains(kv, needle) {
			return true
		}
	}
	found := false
	_ = filepath.WalkDir("/workspace", func(path string, d os.DirEntry, err error) error {
		if err != nil || found || d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() > maxBodyBytes {
			return nil
		}
		content, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(content), needle) {
			found = true
		}
		return nil
	})
	return found
}

func (f *fixture) newSession(workdir string) *session {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	s := &session{
		id:      fmt.Sprintf("ses_fixture_%d", f.nextID),
		workdir: workdir,
		notify:  make(chan struct{}, 1),
	}
	if s.workdir == "" {
		s.workdir = "/workspace"
	}
	f.sessions[s.id] = s
	return s
}

func (f *fixture) session(id string) *session {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sessions[id]
}

// runTurn appends the scripted assistant text and the terminal execution
// success event. Sequences are per session and strictly increasing. When
// turnDelay is set the two events are separated by that pause, during which
// the session counts as busy (see handleWait), so the integration suite can
// interrupt a run mid-stream exactly like a real slow turn.
func (s *session) runTurn(reply string) {
	s.mu.Lock()
	s.activeTurns++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.activeTurns--
		s.mu.Unlock()
	}()

	now := time.Now().UnixMilli()

	s.mu.Lock()
	s.seq++
	s.events = append(s.events, logEvent{
		ID:      fmt.Sprintf("evt_%d", s.seq),
		Created: now,
		Type:    "session.text.ended",
		Durable: durable{AggregateID: s.id, Seq: s.seq, Version: 1},
		Data: eventData{
			SessionID:          s.id,
			AssistantMessageID: "msg_assistant_1",
			Ordinal:            1,
			Text:               reply,
		},
	})
	s.assistTxt = reply
	s.mu.Unlock()
	s.wake()

	if turnDelay > 0 {
		time.Sleep(turnDelay)
	}

	s.mu.Lock()
	s.seq++
	s.events = append(s.events, logEvent{
		ID:      fmt.Sprintf("evt_%d", s.seq),
		Created: now,
		Type:    "session.execution.succeeded",
		Durable: durable{AggregateID: s.id, Seq: s.seq, Version: 1},
		Data:    eventData{SessionID: s.id},
	})
	s.mu.Unlock()
	s.wake()
}

// wake pokes any follower of the durable log.
func (s *session) wake() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
