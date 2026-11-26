// Package agentclient implements provider.Provider against an agent server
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
	"github.com/fayusohenson/multica-ax/internal/provider"
)

const (
	maxErrorBody    = 512
	maxResponseBody = 8 << 20
	maxEventBytes   = 16 << 20
	// maxFileContentBytes is one byte over the 10 MB artifact limit so the
	// caller can still detect an oversized file.
	maxFileContentBytes = 10<<20 + 1
)

// streamIdleTimeout ends an event stream that delivered nothing, not even the
// agent server's 15s keepalive: a tunnel to a lost worker can stay open
// without a peer. A variable so tests can shorten it.
var streamIdleTimeout = time.Minute

type client struct {
	name string
	hc   *http.Client
}

// New returns a provider named name. hc must resolve path-only request URLs
// against the agent server and add its credentials.
func New(name string, hc *http.Client) provider.Provider {
	return &client{name: name, hc: hc}
}

func (c *client) Name() string { return c.name }

func (c *client) Start(ctx context.Context, opts provider.SessionOpts) (provider.Session, error) {
	if strings.TrimSpace(opts.Workdir) == "" {
		return nil, errors.New("agentclient: workdir is required")
	}
	req := agentapi.CreateSessionRequest{Model: opts.Model, Workdir: opts.Workdir}
	if len(opts.Agents) > 0 {
		req.Agent = opts.Agents[0]
	}
	var s agentapi.Session
	if err := c.do(ctx, http.MethodPost, "/v1/sessions", req, &s); err != nil {
		return nil, fmt.Errorf("agentclient: create session: %w", err)
	}
	return c.session(s), nil
}

func (c *client) Attach(ctx context.Context, sessionID string) (provider.Session, error) {
	if sessionID == "" {
		return nil, errors.New("agentclient: session ID is required")
	}
	var s agentapi.Session
	err := c.do(ctx, http.MethodGet, sessionPath(sessionID, ""), nil, &s)
	if isStatus(err, http.StatusNotFound) {
		return nil, fmt.Errorf("agentclient: session %s: %w", sessionID, provider.ErrSessionGone)
	}
	if err != nil {
		return nil, fmt.Errorf("agentclient: attach session %s: %w", sessionID, err)
	}
	return c.session(s), nil
}

func (c *client) session(s agentapi.Session) *session {
	return &session{client: c, id: s.ID, workdir: s.Workdir, streams: map[*context.CancelFunc]struct{}{}}
}

type session struct {
	*client
	id      string
	workdir string

	mu      sync.Mutex
	closed  bool
	streams map[*context.CancelFunc]struct{}
}

func (s *session) SessionID() string { return s.id }

func (s *session) path(suffix string) string { return sessionPath(s.id, suffix) }

func (s *session) checkOpen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return provider.ErrSessionClosed
	}
	return nil
}

func (s *session) SendPrompt(ctx context.Context, text string) (string, error) {
	if err := s.checkOpen(); err != nil {
		return "", err
	}
	var resp agentapi.PromptResponse
	if err := s.do(ctx, http.MethodPost, s.path("/prompt"), agentapi.PromptRequest{Text: text}, &resp); err != nil {
		return "", fmt.Errorf("agentclient: prompt: %w", err)
	}
	return resp.MessageID, nil
}

func (s *session) Events(ctx context.Context, sinceID string) (<-chan provider.Event, error) {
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
		err = errors.Join(err, provider.ErrCursorAhead)
	case isStatus(err, http.StatusNotFound):
		err = errors.Join(err, provider.ErrSessionGone)
	case isStatus(err, http.StatusBadGateway), isStatus(err, http.StatusServiceUnavailable), isStatus(err, http.StatusGatewayTimeout):
		// The router answered inside the tunnel but could not reach the port.
		err = errors.Join(err, provider.ErrAgentUnreachable)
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

	out := make(chan provider.Event)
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
			case out <- toProviderEvent(e):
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

// readSSE calls fn with each event's data until fn returns false or the
// stream ends. Multi-line data is joined with newlines, per the SSE spec.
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

func toProviderEvent(e agentapi.Event) provider.Event {
	out := provider.Event{
		ID:        e.ID,
		Kind:      provider.EventKind(e.Kind),
		Text:      e.Text,
		Timestamp: e.Time,
		Cancelled: e.Cancelled,
		Tool:      e.Tool,
		CallID:    e.CallID,
		Usage:     e.Usage,
	}
	for _, f := range e.Files {
		out.Files = append(out.Files, provider.FileRef{URI: f.URI, MIME: f.MIME, Name: f.Name})
	}
	if len(e.Input) > 0 {
		var input map[string]any
		if json.Unmarshal(e.Input, &input) == nil {
			out.Input = input
		}
	}
	return out
}

func (s *session) LatestEventID(ctx context.Context) (string, error) {
	if err := s.checkOpen(); err != nil {
		return "", err
	}
	var resp agentapi.LatestEventResponse
	if err := s.do(ctx, http.MethodGet, s.path("/events/latest"), nil, &resp); err != nil {
		return "", fmt.Errorf("agentclient: latest event: %w", err)
	}
	return resp.ID, nil
}

func (s *session) History(ctx context.Context) ([]provider.Message, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	var msgs []agentapi.Message
	if err := s.do(ctx, http.MethodGet, s.path("/messages"), nil, &msgs); err != nil {
		return nil, fmt.Errorf("agentclient: history: %w", err)
	}
	out := make([]provider.Message, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, provider.Message{ID: m.ID, Role: m.Role, Text: m.Text, Timestamp: m.Time})
	}
	return out, nil
}

func (s *session) Configure(ctx context.Context, cfg provider.RunConfig) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.do(ctx, http.MethodPut, s.path("/config"), cfg, nil); err != nil {
		return fmt.Errorf("agentclient: configure: %w", err)
	}
	return nil
}

func (s *session) Abort(ctx context.Context) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := s.do(ctx, http.MethodPost, s.path("/abort"), nil, nil); err != nil {
		return fmt.Errorf("agentclient: abort: %w", err)
	}
	return nil
}

// WaitIdle long-polls until the session is idle; the server answers 408
// when its poll window ends first.
func (s *session) WaitIdle(ctx context.Context) error {
	for {
		if err := s.checkOpen(); err != nil {
			return err
		}
		err := s.do(ctx, http.MethodPost, s.path("/wait"), nil, nil)
		switch {
		case err == nil:
			return nil
		case isStatus(err, http.StatusRequestTimeout) && ctx.Err() == nil:
			continue
		case isStatus(err, http.StatusNotFound):
			return fmt.Errorf("agentclient: session %s: %w", s.id, provider.ErrSessionGone)
		default:
			return fmt.Errorf("agentclient: wait: %w", err)
		}
	}
}

func (s *session) FileContent(ctx context.Context, path string) ([]byte, error) {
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
		return nil, fmt.Errorf("agentclient: read %s: %w", path, provider.ErrFileUnavailable)
	case !isOK(resp):
		return nil, fmt.Errorf("agentclient: read %s: %w", path, statusError(resp))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxFileContentBytes))
	if err != nil {
		return nil, fmt.Errorf("agentclient: read %s: %w", path, err)
	}
	return data, nil
}

func (s *session) WriteFile(ctx context.Context, path string, data []byte) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.filePath(path), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if err := s.send(req, nil); err != nil {
		return fmt.Errorf("agentclient: write %s: %w", path, err)
	}
	return nil
}

func (s *session) filePath(path string) string {
	return s.path("/files/" + (&url.URL{Path: strings.TrimPrefix(path, "/")}).EscapedPath())
}

func (s *session) Close(context.Context) error {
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

func (c *client) do(ctx context.Context, method, path string, body, out any) error {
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

func (c *client) send(req *http.Request, out any) error {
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

func isOK(resp *http.Response) bool { return resp.StatusCode >= 200 && resp.StatusCode < 300 }
