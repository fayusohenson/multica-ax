// Package agentclient is the bridge's HTTP client for an agent server
// speaking the agentapi protocol.
package agentclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// ErrSessionClosed is returned by every Session method after Close.
var ErrSessionClosed = errors.New("agentclient: session is closed")

// ErrSessionGone means the server has no such session: start a fresh one
// instead of retrying.
var ErrSessionGone = errors.New("agentclient: session is gone")

// ErrAgentUnreachable means the route to the agent server answered but the
// agent server did not, e.g. it exited inside a running actor.
var ErrAgentUnreachable = errors.New("agentclient: agent server unreachable")

// ErrCursorAhead means the server lost events the client saw, so the client
// must reset its cursor.
var ErrCursorAhead = errors.New("agentclient: event cursor is past the end of the session's events")

// ErrFileUnavailable means the file does not exist or may not be read; unlike
// a transfer failure it is not retried.
var ErrFileUnavailable = errors.New("agentclient: file not available")

const (
	maxErrorBody    = 512
	maxResponseBody = 8 << 20
	maxEventBytes   = 16 << 20
)

// MaxFileContentBytes is the largest file FileContent returns whole.
const MaxFileContentBytes = 10 << 20

// StreamIdleTimeout ends an event stream that delivered nothing, not even a
// keepalive: a tunnel to a lost worker can stay open without a peer.
const StreamIdleTimeout = 4 * agentapi.StreamKeepalive

var streamIdleTimeout = StreamIdleTimeout

// Client opens sessions on one agent server.
type Client struct {
	hc *http.Client
}

// New returns a client whose hc resolves path-only request URLs against the
// agent server and adds its credentials.
func New(hc *http.Client) *Client {
	return &Client{hc: hc}
}

// Start creates a session.
func (c *Client) Start(ctx context.Context, req agentapi.CreateSessionRequest) (*Session, error) {
	var s agentapi.Session
	if err := c.do(ctx, http.MethodPost, "/v1/sessions", req, &s); err != nil {
		return nil, fmt.Errorf("agentclient: create session: %w", err)
	}
	return c.session(s), nil
}

// Attach binds to an existing session without creating one.
func (c *Client) Attach(ctx context.Context, sessionID string) (*Session, error) {
	if sessionID == "" {
		return nil, errors.New("agentclient: session ID is required")
	}
	var s agentapi.Session
	err := c.do(ctx, http.MethodGet, sessionPath(sessionID, ""), nil, &s)
	if isStatus(err, http.StatusNotFound) {
		return nil, fmt.Errorf("agentclient: session %s: %w", sessionID, ErrSessionGone)
	}
	if err != nil {
		return nil, fmt.Errorf("agentclient: attach session %s: %w", sessionID, err)
	}
	return c.session(s), nil
}

func (c *Client) session(s agentapi.Session) *Session {
	return &Session{Client: c, id: s.ID, workdir: s.Workdir, opened: s, streams: map[*context.CancelFunc]struct{}{}}
}

// Session methods are safe for concurrent use.
type Session struct {
	*Client
	id      string
	workdir string
	opened  agentapi.Session

	mu      sync.Mutex
	closed  bool
	streams map[*context.CancelFunc]struct{}
}

// SessionID is the server's session identifier.
func (s *Session) SessionID() string { return s.id }

// Workdir is the session's working directory inside the task.
func (s *Session) Workdir() string { return s.workdir }

// Opened is the session as the server reported it when the handle was opened.
func (s *Session) Opened() agentapi.Session { return s.opened }

func (s *Session) path(suffix string) string { return sessionPath(s.id, suffix) }

func (s *Session) checkOpen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrSessionClosed
	}
	return nil
}

// SendPrompt starts a turn identified by id; resending the current turn's id
// is a no-op. Output arrives on Events.
func (s *Session) SendPrompt(ctx context.Context, id, text string) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.do(ctx, http.MethodPost, s.path("/prompt"), agentapi.PromptRequest{ID: id, Text: text}, nil); err != nil {
		return fmt.Errorf("agentclient: prompt: %w", err)
	}
	return nil
}

// Info reads the session, including its latest turn.
func (s *Session) Info(ctx context.Context) (agentapi.Session, error) {
	if err := s.checkOpen(); err != nil {
		return agentapi.Session{}, err
	}
	var info agentapi.Session
	err := s.do(ctx, http.MethodGet, s.path(""), nil, &info)
	if isStatus(err, http.StatusNotFound) {
		return agentapi.Session{}, fmt.Errorf("agentclient: session %s: %w", s.id, ErrSessionGone)
	}
	if err != nil {
		return agentapi.Session{}, fmt.Errorf("agentclient: session: %w", err)
	}
	return info, nil
}

// Events streams session events after sinceID.
func (s *Session) Events(ctx context.Context, sinceID string) (<-chan agentapi.Event, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	idleTimeout := streamIdleTimeout
	idle := time.AfterFunc(idleTimeout, cancel)
	path := s.path("/events")
	if sinceID != "" {
		path += "?" + url.Values{"after": {sinceID}}.Encode()
	}
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, path, nil)
	if err != nil {
		idle.Stop()
		cancel()
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := s.hc.Do(req)
	if err == nil && !isOK(resp) {
		err = statusError(resp)
		_ = resp.Body.Close()
	}
	switch {
	case isStatus(err, http.StatusRequestedRangeNotSatisfiable):
		err = errors.Join(err, ErrCursorAhead)
	case isStatus(err, http.StatusNotFound):
		err = errors.Join(err, ErrSessionGone)
	case isStatus(err, http.StatusBadGateway), isStatus(err, http.StatusServiceUnavailable), isStatus(err, http.StatusGatewayTimeout):
		// The router answered inside the tunnel but could not reach the port.
		err = errors.Join(err, ErrAgentUnreachable)
	}
	if err != nil {
		idle.Stop()
		cancel()
		// Pooled tunnels may lead to a worker that is gone; re-dial next time.
		s.hc.CloseIdleConnections()
		return nil, fmt.Errorf("agentclient: events: %w", err)
	}

	// The timer also bounded Do; from here it bounds silence.
	idle.Reset(idleTimeout)
	s.mu.Lock()
	s.streams[&cancel] = struct{}{}
	s.mu.Unlock()

	out := make(chan agentapi.Event)
	go func() {
		defer close(out)
		defer func() { _ = resp.Body.Close() }()
		defer func() {
			idle.Stop()
			s.mu.Lock()
			delete(s.streams, &cancel)
			s.mu.Unlock()
			cancel()
			if ctx.Err() == nil {
				s.hc.CloseIdleConnections()
			}
		}()
		readSSE(idleReader{r: resp.Body, timer: idle, timeout: idleTimeout}, func(data []byte) bool {
			var e agentapi.Event
			if json.Unmarshal(data, &e) != nil {
				return true
			}
			select {
			case out <- e:
				return true
			case <-streamCtx.Done():
				return false
			}
		})
	}()
	return out, nil
}

// idleReader pushes its timer back on every read that returns data.
type idleReader struct {
	r       io.Reader
	timer   *time.Timer
	timeout time.Duration
}

func (r idleReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.timer.Reset(r.timeout)
	}
	return n, err
}

// readSSE joins multi-line data with newlines, per the SSE spec.
func readSSE(r io.Reader, fn func(data []byte) bool) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, maxEventBytes)
	var data bytes.Buffer
	for scanner.Scan() {
		line := scanner.Bytes()
		switch {
		case len(line) == 0:
			if data.Len() > 0 && !fn(data.Bytes()) {
				return
			}
			data.Reset()
		case bytes.HasPrefix(line, []byte("data:")):
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.Write(bytes.TrimPrefix(bytes.TrimPrefix(line, []byte("data:")), []byte(" ")))
		}
	}
}

// LatestEventID returns the current end of the event log.
func (s *Session) LatestEventID(ctx context.Context) (string, error) {
	if err := s.checkOpen(); err != nil {
		return "", err
	}
	var resp agentapi.LatestEventResponse
	if err := s.do(ctx, http.MethodGet, s.path("/events/latest"), nil, &resp); err != nil {
		return "", fmt.Errorf("agentclient: latest event: %w", err)
	}
	return resp.ID, nil
}

// Configure applies the per-run configuration; call it between turns.
func (s *Session) Configure(ctx context.Context, cfg agentapi.RunConfig) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.do(ctx, http.MethodPut, s.path("/config"), cfg, nil); err != nil {
		return fmt.Errorf("agentclient: configure: %w", err)
	}
	return nil
}

// Abort interrupts the active turn; aborting an idle session is not an error.
func (s *Session) Abort(ctx context.Context) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.do(ctx, http.MethodPost, s.path("/abort"), nil, nil); err != nil {
		return fmt.Errorf("agentclient: abort: %w", err)
	}
	return nil
}

// WaitIdle long-polls until the session is idle; the server answers 408 when
// its poll window ends first.
func (s *Session) WaitIdle(ctx context.Context) error {
	for {
		if err := s.checkOpen(); err != nil {
			return err
		}
		err := retryTransient(ctx, func() error { return s.do(ctx, http.MethodPost, s.path("/wait"), nil, nil) })
		switch {
		case err == nil:
			return nil
		case isStatus(err, http.StatusRequestTimeout) && ctx.Err() == nil:
			continue
		case isStatus(err, http.StatusNotFound):
			return fmt.Errorf("agentclient: session %s: %w", s.id, ErrSessionGone)
		default:
			return fmt.Errorf("agentclient: wait: %w", err)
		}
	}
}

// PrepareWorkspace starts cloning or fetching the repositories. The session
// is busy until that ends; Info then holds the outcome.
func (s *Session) PrepareWorkspace(ctx context.Context, repos []agentapi.Repo) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	err := retryTransient(ctx, func() error {
		return s.do(ctx, http.MethodPut, s.path("/workspace"), agentapi.WorkspaceRequest{Repos: repos}, nil)
	})
	if isStatus(err, http.StatusNotFound) {
		return fmt.Errorf("agentclient: session %s: %w", s.id, ErrSessionGone)
	}
	if err != nil {
		return fmt.Errorf("agentclient: workspace: %w", err)
	}
	return nil
}

// ClearSkills removes the session's skills.
func (s *Session) ClearSkills(ctx context.Context) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.do(ctx, http.MethodDelete, s.path("/skills"), nil, nil); err != nil {
		return fmt.Errorf("agentclient: clear skills: %w", err)
	}
	return nil
}

// WriteSkillFile writes one file of the session's skill name.
func (s *Session) WriteSkillFile(ctx context.Context, name, path string, data []byte) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.put(ctx, s.path("/skills/"+url.PathEscape(name)+"/"+escapePath(path)), data); err != nil {
		return fmt.Errorf("agentclient: write skill %s file %s: %w", name, path, err)
	}
	return nil
}

// FileContent reads one file relative to the session workdir.
func (s *Session) FileContent(ctx context.Context, path string) ([]byte, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.filePath(path), nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("agentclient: read %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, fmt.Errorf("agentclient: read %s: %w", path, ErrFileUnavailable)
	case !isOK(resp):
		return nil, fmt.Errorf("agentclient: read %s: %w", path, statusError(resp))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxFileContentBytes+1))
	if err != nil {
		return nil, fmt.Errorf("agentclient: read %s: %w", path, err)
	}
	return data, nil
}

// WriteFile writes one file relative to the session workdir.
func (s *Session) WriteFile(ctx context.Context, path string, data []byte) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.put(ctx, s.filePath(path), data); err != nil {
		return fmt.Errorf("agentclient: write %s: %w", path, err)
	}
	return nil
}

func (s *Session) put(ctx context.Context, target string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	return s.send(req, nil)
}

func (s *Session) filePath(path string) string { return s.path("/files/" + escapePath(path)) }

func escapePath(path string) string {
	return (&url.URL{Path: strings.TrimPrefix(path, "/")}).EscapedPath()
}

// Close releases the session handle and ends its event streams without
// affecting the agent server.
func (s *Session) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for cancel := range s.streams {
		(*cancel)()
	}
	clear(s.streams)
	return nil
}

func sessionPath(id, suffix string) string {
	return "/v1/sessions/" + url.PathEscape(id) + suffix
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	return c.send(req, out)
}

func (c *Client) send(req *http.Request, out any) error {
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if !isOK(resp) {
		return statusError(resp)
	}
	body := io.LimitReader(resp.Body, maxResponseBody)
	if out == nil {
		_, _ = io.Copy(io.Discard, body)
		return nil
	}
	return json.NewDecoder(body).Decode(out)
}

const transientAttempts = 3

var transientBackoff = 500 * time.Millisecond

// retryTransient retries an idempotent request that failed in transport or
// at the route to the agent server.
func retryTransient(ctx context.Context, op func() error) error {
	backoff := transientBackoff
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil || attempt == transientAttempts || ctx.Err() != nil || !isTransient(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

func isTransient(err error) bool {
	if se, ok := errors.AsType[*statusErr](err); ok {
		return se.code == http.StatusBadGateway || se.code == http.StatusServiceUnavailable || se.code == http.StatusGatewayTimeout
	}
	return !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

type statusErr struct {
	code    int
	message string
}

func (e *statusErr) Error() string { return fmt.Sprintf("HTTP %d: %s", e.code, e.message) }

func statusError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	return &statusErr{code: resp.StatusCode, message: strings.TrimSpace(string(body))}
}

func isStatus(err error, code int) bool {
	se, ok := errors.AsType[*statusErr](err)
	return ok && se.code == code
}

// IsUnauthorized reports a 401 from the agent server.
func IsUnauthorized(err error) bool { return isStatus(err, http.StatusUnauthorized) }

func isOK(resp *http.Response) bool { return resp.StatusCode >= 200 && resp.StatusCode < 300 }
