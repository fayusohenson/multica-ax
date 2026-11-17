// Package opencode implements the provider abstraction against an OpenCode V2
// server: session start/attach, the durable event stream, and the few
// operations a run needs.
package opencode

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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/provider"
)

const (
	providerName = "opencode"
	// maxErrorBody bounds how much of a non-2xx response is echoed into an error.
	maxErrorBody = 512
	// maxEventBytes bounds one SSE data line. It matches upstream's own SSE
	// consumer cap.
	maxEventBytes = 16 << 20
	// maxFileContentBytes bounds one artifact body read. It is one byte over
	// the 10 MB delivery limit so DeliverArtifacts can still detect oversize.
	maxFileContentBytes = 10<<20 + 1

	// maxResponseBytes bounds how much of a 2xx JSON response doJSON reads,
	// matching the sibling multicaclient cap. It keeps a hostile or broken
	// actor server from ballooning memory on the drain (out == nil) and
	// decode (out != nil) paths.
	maxResponseBytes = 8 << 20

	createSessionPath = "/api/session"
)

var (
	errWorkdirRequired = errors.New("opencode: workdir is required")
	errEmptySessionID  = errors.New("opencode: session ID is required")
)

// providerClient starts sessions against one actor's OpenCode server.
type providerClient struct {
	hc *http.Client
}

// NewOpenCode returns an OpenCode V2 provider. Requests go through hc, the actor's router client: it resolves relative request URLs and injects the router target plus Basic auth.
func NewOpenCode(hc *http.Client) provider.Provider {
	return &providerClient{hc: hc}
}

func (p *providerClient) Name() string { return providerName }

func (p *providerClient) Start(ctx context.Context, opts provider.SessionOpts) (provider.Session, error) {
	if strings.TrimSpace(opts.Workdir) == "" {
		return nil, errWorkdirRequired
	}
	body := struct {
		Agent    string    `json:"agent,omitempty"`
		Model    *modelRef `json:"model,omitempty"`
		Location struct {
			Directory string `json:"directory"`
		} `json:"location"`
	}{}
	body.Location.Directory = opts.Workdir
	// OpenCode V2 session creation accepts a single agent; opts.Agents may list several, so use the first.
	if len(opts.Agents) > 0 {
		body.Agent = opts.Agents[0]
	}
	if opts.Model != "" {
		model, err := parseModelRef(opts.Model)
		if err != nil {
			return nil, err
		}
		body.Model = &model
	}

	var response struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := doJSON(ctx, p.hc, http.MethodPost, createSessionPath, nil, body, &response); err != nil {
		return nil, fmt.Errorf("opencode: create session: %w", err)
	}
	if response.Data.ID == "" {
		return nil, errors.New("opencode: create session: response missing data.id")
	}
	return p.newSession(response.Data.ID, opts.Workdir), nil
}

// Attach binds to an existing session via GET /api/session/:sessionID. It never
// creates a session; a bridge restart uses it to resume work on the actor.
func (p *providerClient) Attach(ctx context.Context, sessionID string, opts provider.SessionOpts) (provider.Session, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, errEmptySessionID
	}
	var response struct {
		Data struct {
			ID       string `json:"id"`
			Location struct {
				Directory string `json:"directory"`
			} `json:"location"`
		} `json:"data"`
	}
	if err := doJSON(ctx, p.hc, http.MethodGet, "/api/session/"+url.PathEscape(sessionID), nil, nil, &response); err != nil {
		var se *httpStatusError
		if errors.As(err, &se) && se.status == http.StatusNotFound {
			// The session reference is definitively gone; classify it so
			// callers fall back to a fresh session instead of retrying.
			return nil, fmt.Errorf("opencode: attach session: HTTP 404: %w", provider.ErrSessionGone)
		}
		return nil, fmt.Errorf("opencode: attach session: %w", err)
	}
	id := response.Data.ID
	if id == "" {
		id = sessionID
	}
	workdir := response.Data.Location.Directory
	if workdir == "" {
		workdir = opts.Workdir
	}
	if strings.TrimSpace(workdir) == "" {
		return nil, fmt.Errorf("opencode: attach session: %w", errWorkdirRequired)
	}
	return p.newSession(id, workdir), nil
}

// newSession is the single construction path shared by Start and Attach.
func (p *providerClient) newSession(id, workdir string) *session {
	return &session{hc: p.hc, id: id, workdir: workdir}
}

// modelRef is OpenCode's Model.Ref wire shape.
type modelRef struct {
	ProviderID string `json:"providerID"`
	ID         string `json:"id"`
	Variant    string `json:"variant,omitempty"`
}

// parseModelRef parses OpenCode's model string grammar provider/id#variant
// (mirroring Model.Ref.parse in the pinned release).
func parseModelRef(input string) (modelRef, error) {
	slash := strings.Index(input, "/")
	if slash <= 0 {
		return modelRef{}, fmt.Errorf("opencode: invalid model reference %q: want provider/id[#variant]", input)
	}
	providerID := input[:slash]
	rest := input[slash+1:]
	id, variant, hasVariant := strings.Cut(rest, "#")
	if id == "" || strings.Contains(providerID, "#") {
		return modelRef{}, fmt.Errorf("opencode: invalid model reference %q: want provider/id[#variant]", input)
	}
	if hasVariant && (variant == "" || strings.Contains(variant, "#")) {
		return modelRef{}, fmt.Errorf("opencode: invalid model reference %q: want provider/id[#variant]", input)
	}
	return modelRef{ProviderID: providerID, ID: id, Variant: variant}, nil
}

// session is one OpenCode session inside an actor.
type session struct {
	hc      *http.Client
	id      string
	workdir string

	mu      sync.Mutex
	closed  bool
	cancels []*streamCancel

	// toolNames remembers the tool name each tool-call id carried on
	// session.tool.input.started (the only durable event that names the
	// tool), so the later called/succeeded/failed transcripts can carry the
	// name like Multica's own daemon tool messages. Grows by one entry per
	// tool call in the session's lifetime — the durable log is append-only,
	// so replay after reconnect sees the same names.
	toolNamesMu sync.Mutex
	toolNames   map[string]string
}

// rememberTool records one tool name. Safe on a nil map.
func (s *session) rememberTool(callID, name string) {
	if callID == "" || name == "" {
		return
	}
	s.toolNamesMu.Lock()
	defer s.toolNamesMu.Unlock()
	if s.toolNames == nil {
		s.toolNames = map[string]string{}
	}
	if _, ok := s.toolNames[callID]; !ok {
		s.toolNames[callID] = name
	}
}

// toolName looks up a remembered tool name, "" when unknown.
func (s *session) toolName(callID string) string {
	if callID == "" {
		return ""
	}
	s.toolNamesMu.Lock()
	defer s.toolNamesMu.Unlock()
	return s.toolNames[callID]
}

// streamCancel identifies one live event stream in the session's registry so
// removeCancel can drop it by pointer (cancel funcs are not comparable).
type streamCancel struct {
	cancel context.CancelFunc
}

func (s *session) SessionID() string { return s.id }

// checkClosed rejects every Session method after Close.
func (s *session) checkClosed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return provider.ErrSessionClosed
	}
	return nil
}

func (s *session) SendPrompt(ctx context.Context, text string) (string, error) {
	if err := s.checkClosed(); err != nil {
		return "", err
	}
	body := struct {
		Text string `json:"text"`
	}{Text: text}
	var response struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := doJSON(ctx, s.hc, http.MethodPost, s.path("/prompt"), nil, body, &response); err != nil {
		return "", fmt.Errorf("opencode: send prompt: %w", err)
	}
	if response.Data.ID == "" {
		return "", errors.New("opencode: send prompt: response missing data.id")
	}
	return response.Data.ID, nil
}

func (s *session) Events(ctx context.Context, sinceID string) (<-chan provider.Event, error) {
	if err := s.checkClosed(); err != nil {
		return nil, err
	}
	after, hasAfter, err := parseCursor(sinceID)
	if err != nil {
		return nil, err
	}

	// Live events flow on the global /api/event bus. The durable per-session
	// log endpoint (/api/experimental/session/:id/log) cannot serve them with
	// the real opencode server: its CLI never sets Server.Options.events.persist
	// (Bus.persist defaults to false), so the durable event table stays empty
	// and the log stream only ever emits the log.synced watermark. Verified
	// against the v2.3.0 binary.
	//
	// /api/event is volatile by contract: no server-side replay of events
	// committed before the stream opened. readEvents still skips frames at or
	// below sinceID, so a server that does replay from a cursor works
	// unchanged; against the real server, gap recovery after a crash falls
	// back to Session history (see the run-recovery follow-up).
	// streamCtx is derived before the request is built so cancelling it (what
	// Close does) also cancels the in-flight HTTP request; a reader parked in
	// Scanner.Scan on a quiet follow=true stream would otherwise stay blocked
	// until the caller's context expires.
	streamCtx, cancel := context.WithCancel(ctx)
	request, err := http.NewRequestWithContext(streamCtx, http.MethodGet, "/api/event", nil)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("opencode: event request: %w", err)
	}
	request.Header.Set("Accept", "text/event-stream")

	response, err := s.hc.Do(request)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("opencode: event stream: %w", err)
	}
	if !isOK(response) {
		responseErr := responseError(response)
		cancel()
		_ = response.Body.Close()
		return nil, fmt.Errorf("opencode: event stream: %w", responseErr)
	}

	handle := &streamCancel{cancel: cancel}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		_ = response.Body.Close()
		return nil, provider.ErrSessionClosed
	}
	s.cancels = append(s.cancels, handle)
	s.mu.Unlock()

	events := make(chan provider.Event)
	go func() {
		defer s.removeCancel(handle)
		defer close(events)
		defer cancel()
		defer func() { _ = response.Body.Close() }()
		s.readEvents(streamCtx, response.Body, after, hasAfter, events)
	}()
	return events, nil
}

// removeCancel drops one stream's registration once that stream has ended on
// its own, so Close only cancels still-live streams.
func (s *session) removeCancel(handle *streamCancel) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, registered := range s.cancels {
		if registered == handle {
			s.cancels = append(s.cancels[:i], s.cancels[i+1:]...)
			return
		}
	}
}

// WaitIdle blocks until the session's agent loop is idle (POST the
// experimental wait route): it returns immediately when no execution is
// active and blocks while one runs, so a bounded caller can distinguish a
// turn that is still running from one that settled while the bridge was down.
// A missing session is ErrSessionGone.
func (s *session) WaitIdle(ctx context.Context) error {
	if err := s.checkClosed(); err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"/api/experimental/session/"+url.PathEscape(s.id)+"/wait", nil)
	if err != nil {
		return fmt.Errorf("opencode: wait for idle request: %w", err)
	}
	response, err := s.hc.Do(request)
	if err != nil {
		return fmt.Errorf("opencode: wait for idle: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
	if !isOK(response) {
		err := responseError(response)
		var se *httpStatusError
		if errors.As(err, &se) && se.status == http.StatusNotFound {
			return fmt.Errorf("opencode: wait for idle: HTTP 404: %w", provider.ErrSessionGone)
		}
		return fmt.Errorf("opencode: wait for idle: %w", err)
	}
	return nil
}

// maxSafeSeq is the largest event sequence the real server accepts in the
// `after` query: Event.Seq is an Effect Schema.Int, whose domain is JS safe
// integers — math.MaxInt64 is rejected with "Expected an integer". It stays
// far above every real per-session sequence, so the watermark-only query
// behaves identically.
const maxSafeSeq = int64(1)<<53 - 1

// LatestEventID reads the session log's replay watermark. V2 emits one
// `log.synced` marker at the captured watermark even when the query window is
// empty, so asking for everything after maxSafeSeq returns just the marker
// (the durable seq of the session's newest event) without replaying history.
func (s *session) LatestEventID(ctx context.Context) (string, error) {
	if err := s.checkClosed(); err != nil {
		return "", err
	}
	query := url.Values{}
	query.Set("after", strconv.FormatInt(maxSafeSeq, 10))
	query.Set("follow", "false")
	endpoint := &url.URL{
		Path:     "/api/experimental/session/" + url.PathEscape(s.id) + "/log",
		RawQuery: query.Encode(),
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return "", fmt.Errorf("opencode: latest event id request: %w", err)
	}
	request.Header.Set("Accept", "text/event-stream")

	response, err := s.hc.Do(request)
	if err != nil {
		return "", fmt.Errorf("opencode: latest event id: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if !isOK(response) {
		return "", fmt.Errorf("opencode: latest event id: %w", responseError(response))
	}
	return readSyncedSeq(response.Body)
}

// sseLineAssembler accumulates the `data:` fields of one SSE frame. Callers
// feed each raw scanner line; a blank line terminates the frame and yields the
// data lines joined with "\n" per the SSE spec. Comments and non-data fields
// are ignored.
type sseLineAssembler struct {
	dataLines []string
}

// line consumes one raw scanner line. It returns the assembled payload when
// the line terminates a frame carrying data, and ("", false) otherwise.
func (a *sseLineAssembler) line(raw string) (string, bool) {
	line := strings.TrimSuffix(raw, "\r")
	switch {
	case line == "":
		if len(a.dataLines) == 0 {
			return "", false
		}
		payload := strings.Join(a.dataLines, "\n")
		a.dataLines = a.dataLines[:0]
		return payload, true
	case strings.HasPrefix(line, ":"):
		return "", false
	default:
		field, value, found := strings.Cut(line, ":")
		if found && field == "data" {
			// The SSE spec strips one optional space after the colon.
			a.dataLines = append(a.dataLines, strings.TrimPrefix(value, " "))
		}
		return "", false
	}
}

// readSyncedSeq scans SSE frames for the log.synced marker and returns its
// durable seq. No marker (or a marker without a seq) yields "".
func readSyncedSeq(body io.Reader) (string, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxEventBytes)

	var assembler sseLineAssembler
	for scanner.Scan() {
		payload, complete := assembler.line(scanner.Text())
		if !complete {
			continue
		}
		var marker struct {
			Type string `json:"type"`
			Seq  int64  `json:"seq"`
		}
		if err := json.Unmarshal([]byte(payload), &marker); err != nil {
			return "", fmt.Errorf("opencode: latest event id: invalid event payload: %w", err)
		}
		if marker.Type == EventLogSynced && marker.Seq > 0 {
			return strconv.FormatInt(marker.Seq, 10), nil
		}
	}
	if err := scanner.Err(); err != nil {
		return "", fmt.Errorf("opencode: latest event id: %w", err)
	}
	return "", nil
}

// readEvents parses SSE frames and dispatches payloads. It drops events for other sessions, events at or below the cursor, and unmapped types. A read or payload failure emits one error event carrying the last valid cursor, then the caller closes the channel.
func (s *session) readEvents(ctx context.Context, body io.Reader, after int64, hasAfter bool, out chan<- provider.Event) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxEventBytes)

	lastID := ""
	if hasAfter {
		lastID = strconv.FormatInt(after, 10)
	}
	var assembler sseLineAssembler

	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		payload, complete := assembler.line(scanner.Text())
		if !complete {
			continue
		}
		ok, id := s.dispatchPayload(ctx, payload, after, hasAfter, lastID, out)
		if id != "" {
			lastID = id
		}
		if !ok {
			return
		}
	}

	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		s.emitError(ctx, out, cursorID(lastID), fmt.Sprintf("opencode: event stream: %v", err))
	}
}

// dispatchPayload handles one assembled SSE data payload. It returns ok=false
// when the stream must stop (malformed payload, a known event with unreadable
// data, or cancellation) and the cursor ID observed in this payload, if any.
func (s *session) dispatchPayload(ctx context.Context, payload string, after int64, hasAfter bool, lastID string, out chan<- provider.Event) (bool, string) {
	envelope, err := parseEnvelope([]byte(payload))
	if err != nil {
		s.emitError(ctx, out, cursorID(lastID), fmt.Sprintf("invalid event payload: %v", err))
		return false, ""
	}
	if envelope.Type == EventLogSynced || dataSessionID(envelope) != s.id {
		return true, ""
	}
	if hasAfter && envelope.Durable != nil && envelope.Durable.Seq <= after {
		return true, ""
	}
	if envelope.Durable != nil && envelope.Durable.Seq > 0 {
		lastID = strconv.FormatInt(envelope.Durable.Seq, 10)
	}
	// session.tool.input.started carries the tool name; it is recorded, not
	// forwarded — the later called/succeeded/failed events enrich with it.
	if envelope.Type == EventToolInputStarted {
		var data struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			s.emitError(ctx, out, cursorID(lastID), fmt.Sprintf("invalid %s event payload: %v", envelope.Type, err))
			return false, ""
		}
		s.rememberTool(data.ID, data.Name)
		return true, lastID
	}
	event, ok, err := mapEnvelope(envelope.Type, envelope)
	if err != nil {
		s.emitError(ctx, out, cursorID(lastID), fmt.Sprintf("invalid %s event payload: %v", envelope.Type, err))
		return false, ""
	}
	if !ok {
		return true, lastID
	}
	if event.Kind == provider.EventToolCall || event.Kind == provider.EventToolResult {
		event.Tool = s.toolName(event.CallID)
	}
	select {
	case out <- event:
		return true, lastID
	case <-ctx.Done():
		return false, ""
	}
}

// cursorID renders a valid cursor. An error before any event has been seen and
// without a sinceID uses "0", an explicit no-cursor placeholder: consumers must
// only persist positive decimal sequences.
func cursorID(lastID string) string {
	if lastID == "" {
		return "0"
	}
	return lastID
}

func (s *session) emitError(ctx context.Context, out chan<- provider.Event, id, text string) {
	select {
	case out <- provider.Event{
		ID:        id,
		Kind:      provider.EventError,
		Text:      text,
		Timestamp: time.Now(),
	}:
	case <-ctx.Done():
	}
}

// History reads the active session context via GET /api/session/:id/context. It returns user and assistant messages in server order; every other projected message type is skipped: only prompt text and admitted message IDs are matched.
func (s *session) History(ctx context.Context) ([]provider.Message, error) {
	if err := s.checkClosed(); err != nil {
		return nil, err
	}
	var response struct {
		Data []struct {
			ID   string `json:"id"`
			Type string `json:"type"`
			Text string `json:"text"`
			Time struct {
				Created int64 `json:"created"`
			} `json:"time"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"data"`
	}
	if err := doJSON(ctx, s.hc, http.MethodGet, s.path("/context"), nil, nil, &response); err != nil {
		return nil, fmt.Errorf("opencode: history: %w", err)
	}

	messages := make([]provider.Message, 0, len(response.Data))
	for _, item := range response.Data {
		switch item.Type {
		case "user":
			messages = append(messages, provider.Message{
				ID:        item.ID,
				Role:      "user",
				Text:      item.Text,
				Timestamp: time.UnixMilli(item.Time.Created),
			})
		case "assistant":
			var text strings.Builder
			for _, block := range item.Content {
				if block.Type == "text" {
					text.WriteString(block.Text)
				}
			}
			messages = append(messages, provider.Message{
				ID:        item.ID,
				Role:      "assistant",
				Text:      text.String(),
				Timestamp: time.UnixMilli(item.Time.Created),
			})
		}
	}
	return messages, nil
}

func (s *session) Abort(ctx context.Context) error {
	if err := s.checkClosed(); err != nil {
		return err
	}
	if err := doJSON(ctx, s.hc, http.MethodPost, s.path("/interrupt"), nil, nil, nil); err != nil {
		return fmt.Errorf("opencode: abort: %w", err)
	}
	return nil
}

func (s *session) Diff(ctx context.Context) ([]byte, error) {
	if err := s.checkClosed(); err != nil {
		return nil, err
	}
	var response struct {
		Data []struct {
			Patch string `json:"patch"`
		} `json:"data"`
	}
	if err := doJSON(ctx, s.hc, http.MethodGet, s.path("/diff"), nil, nil, &response); err != nil {
		return nil, fmt.Errorf("opencode: diff: %w", err)
	}
	patches := make([]string, 0, len(response.Data))
	for _, file := range response.Data {
		patches = append(patches, file.Patch)
	}
	if len(patches) == 0 {
		return nil, nil
	}
	return []byte(strings.Join(patches, "\n")), nil
}

func (s *session) FileContent(ctx context.Context, path string) ([]byte, error) {
	if err := s.checkClosed(); err != nil {
		return nil, err
	}
	relative := strings.TrimPrefix(path, "/")
	endpoint := &url.URL{
		Path:     "/api/fs/read/" + relative,
		RawQuery: url.Values{"location[directory]": {s.workdir}}.Encode(),
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("opencode: read file: %w", err)
	}

	response, err := s.hc.Do(request)
	if err != nil {
		return nil, fmt.Errorf("opencode: read file: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if !isOK(response) {
		readErr := responseError(response)
		if response.StatusCode == http.StatusForbidden || response.StatusCode == http.StatusNotFound {
			return nil, fmt.Errorf("opencode: read file: %w: %w", provider.ErrFileUnavailable, readErr)
		}
		return nil, fmt.Errorf("opencode: read file: %w", readErr)
	}
	content, err := io.ReadAll(io.LimitReader(response.Body, maxFileContentBytes))
	if err != nil {
		return nil, fmt.Errorf("opencode: read file: %w", err)
	}
	return content, nil
}

// WriteFile writes one file relative to the session workdir via OpenCode's
// experimental fs write endpoint (missing parent directories are created).
// It materializes per-run agent configuration into the actor workspace; the
// endpoint is not confined to the location, so callers must pass paths under
// the workdir only.
func (s *session) WriteFile(ctx context.Context, path string, data []byte) error {
	if err := s.checkClosed(); err != nil {
		return err
	}
	relative := strings.TrimPrefix(path, "/")
	endpoint := &url.URL{
		Path:     "/api/experimental/fs/write",
		RawQuery: url.Values{"location[directory]": {s.workdir}, "path": {relative}}.Encode(),
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("opencode: write file: %w", err)
	}
	request.Header.Set("Content-Type", "application/octet-stream")

	response, err := s.hc.Do(request)
	if err != nil {
		return fmt.Errorf("opencode: write file: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
	if !isOK(response) {
		return fmt.Errorf("opencode: write file: %w", responseError(response))
	}
	return nil
}

func (s *session) Close(_ context.Context) error {
	s.mu.Lock()
	s.closed = true
	streams := s.cancels
	s.cancels = nil
	s.mu.Unlock()
	for _, stream := range streams {
		stream.cancel()
	}
	return nil
}

func (s *session) path(suffix string) string {
	return "/api/session/" + url.PathEscape(s.id) + suffix
}

// parseCursor turns a provider Event.ID back into the exclusive `after` value.
func parseCursor(sinceID string) (int64, bool, error) {
	if sinceID == "" {
		return 0, false, nil
	}
	seq, err := strconv.ParseInt(sinceID, 10, 64)
	if err != nil || seq < 0 {
		return 0, false, fmt.Errorf("opencode: invalid event cursor %q", sinceID)
	}
	return seq, true, nil
}

// doJSON performs one JSON request with a relative path. The actor transport
// resolves it and adds router/auth headers.
func doJSON(ctx context.Context, hc *http.Client, method, path string, query url.Values, body, out any) error {
	var requestBody io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		requestBody = bytes.NewReader(encoded)
	}
	endpoint := &url.URL{Path: path}
	if len(query) > 0 {
		endpoint.RawQuery = query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint.String(), requestBody)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Accept", "application/json")

	response, err := hc.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if !isOK(response) {
		return responseError(response)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// httpStatusError is a non-2xx provider response with a bounded body text
// that never includes request credentials. The status is typed so callers can
// classify responses (e.g. 404 from Attach means the session is gone).
type httpStatusError struct {
	status  int
	message string
}

func (e *httpStatusError) Error() string {
	if e.message == "" {
		return fmt.Sprintf("HTTP %d", e.status)
	}
	return fmt.Sprintf("HTTP %d: %s", e.status, e.message)
}

// isOK reports whether the response status is 2xx.
func isOK(response *http.Response) bool {
	return response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices
}

// responseError builds a *httpStatusError from a non-2xx response.
func responseError(response *http.Response) error {
	var body strings.Builder
	_, _ = io.Copy(&body, io.LimitReader(response.Body, maxErrorBody))
	message := strings.TrimSpace(body.String())
	return &httpStatusError{status: response.StatusCode, message: message}
}
