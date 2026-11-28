package opencode

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

const (
	maxErrorBody     = 512
	maxEventBytes    = 16 << 20
	maxResponseBytes = 8 << 20
)

var (
	errWorkdirRequired = errors.New("opencode: workdir is required")
	errEmptySessionID  = errors.New("opencode: session ID is required")
	// errSessionGone means the OpenCode server has no such session.
	errSessionGone = errors.New("opencode: session is gone")
)

// createSession starts a session in workdir on the OpenCode V2 server hc
// talks to; hc must resolve path-only request URLs against the server and add
// its credentials. model uses OpenCode's provider/id[#variant] grammar; model
// and agent may be empty.
func createSession(ctx context.Context, hc *http.Client, workdir, model, agent string) (*session, error) {
	if strings.TrimSpace(workdir) == "" {
		return nil, errWorkdirRequired
	}
	var body struct {
		Agent    string    `json:"agent,omitempty"`
		Model    *modelRef `json:"model,omitempty"`
		Location struct {
			Directory string `json:"directory"`
		} `json:"location"`
	}
	body.Location.Directory = workdir
	body.Agent = agent
	if model != "" {
		ref, err := parseModelRef(model)
		if err != nil {
			return nil, err
		}
		body.Model = &ref
	}

	var response struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := doJSON(ctx, hc, http.MethodPost, "/api/session", body, &response); err != nil {
		return nil, fmt.Errorf("opencode: create session: %w", err)
	}
	if response.Data.ID == "" {
		return nil, errors.New("opencode: create session: response missing data.id")
	}
	return &session{hc: hc, id: response.Data.ID}, nil
}

// attach binds to an existing session.
func attach(ctx context.Context, hc *http.Client, sessionID string) (*session, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, errEmptySessionID
	}
	var response struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := doJSON(ctx, hc, http.MethodGet, "/api/session/"+url.PathEscape(sessionID), nil, &response); err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("opencode: attach session: HTTP 404: %w", errSessionGone)
		}
		return nil, fmt.Errorf("opencode: attach session: %w", err)
	}
	return &session{hc: hc, id: cmp.Or(response.Data.ID, sessionID)}, nil
}

// modelRef is OpenCode's Model.Ref wire shape.
type modelRef struct {
	ProviderID string `json:"providerID"`
	ID         string `json:"id"`
	Variant    string `json:"variant,omitempty"`
}

// parseModelRef parses OpenCode's "provider/id[#variant]" model grammar.
func parseModelRef(input string) (modelRef, error) {
	providerID, rest, _ := strings.Cut(input, "/")
	id, variant, hasVariant := strings.Cut(rest, "#")
	if providerID == "" || id == "" || strings.Contains(providerID, "#") ||
		(hasVariant && (variant == "" || strings.Contains(variant, "#"))) {
		return modelRef{}, fmt.Errorf("opencode: invalid model reference %q: want provider/id[#variant]", input)
	}
	return modelRef{ProviderID: providerID, ID: id, Variant: variant}, nil
}

type session struct {
	hc *http.Client
	id string
}

// switchModel sets the model later prompts run on.
func (s *session) switchModel(ctx context.Context, model string) error {
	ref, err := parseModelRef(model)
	if err != nil {
		return err
	}
	body := struct {
		Model modelRef `json:"model"`
	}{ref}
	if err := doJSON(ctx, s.hc, http.MethodPost, s.path("/model"), body, nil); err != nil {
		return fmt.Errorf("opencode: switch model: %w", err)
	}
	return nil
}

func (s *session) sendPrompt(ctx context.Context, text string) (string, error) {
	body := struct {
		Text string `json:"text"`
	}{Text: text}
	var response struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := doJSON(ctx, s.hc, http.MethodPost, s.path("/prompt"), body, &response); err != nil {
		return "", fmt.Errorf("opencode: send prompt: %w", err)
	}
	if response.Data.ID == "" {
		return "", errors.New("opencode: send prompt: response missing data.id")
	}
	return response.Data.ID, nil
}

// events streams the global /api/event bus filtered to this session until ctx
// is cancelled or the stream ends. The bus does not replay, so the stream is
// opened before the prompt is sent. (The durable per-session log is unusable:
// the opencode CLI never enables event persistence.)
func (s *session) events(ctx context.Context) (<-chan agentapi.Event, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "/api/event", nil)
	if err != nil {
		return nil, fmt.Errorf("opencode: event request: %w", err)
	}
	request.Header.Set("Accept", "text/event-stream")

	response, err := s.hc.Do(request)
	if err != nil {
		return nil, fmt.Errorf("opencode: event stream: %w", err)
	}
	if !isOK(response) {
		responseErr := responseError(response)
		_ = response.Body.Close()
		return nil, fmt.Errorf("opencode: event stream: %w", responseErr)
	}

	events := make(chan agentapi.Event)
	go func() {
		defer close(events)
		defer func() { _ = response.Body.Close() }()
		r := eventReader{sessionID: s.id, out: events}
		r.read(ctx, response.Body)
	}()
	return events, nil
}

// waitIdle blocks until no execution is active on the session.
func (s *session) waitIdle(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "/api/experimental/session/"+url.PathEscape(s.id)+"/wait", nil)
	if err != nil {
		return fmt.Errorf("opencode: wait for idle request: %w", err)
	}
	if err := send(s.hc, request, nil); err != nil {
		if isNotFound(err) {
			return fmt.Errorf("opencode: wait for idle: HTTP 404: %w", errSessionGone)
		}
		return fmt.Errorf("opencode: wait for idle: %w", err)
	}
	return nil
}

func (s *session) abort(ctx context.Context) error {
	if err := doJSON(ctx, s.hc, http.MethodPost, s.path("/interrupt"), nil, nil); err != nil {
		return fmt.Errorf("opencode: abort: %w", err)
	}
	return nil
}

func (s *session) path(suffix string) string {
	return "/api/session/" + url.PathEscape(s.id) + suffix
}

// sseLineAssembler accumulates the data lines of one SSE frame.
type sseLineAssembler struct {
	dataLines []string
}

// line consumes one raw line and returns the frame's joined data when the line
// ends a frame that carried data.
func (a *sseLineAssembler) line(raw string) (string, bool) {
	line := strings.TrimSuffix(raw, "\r")
	if line == "" {
		if len(a.dataLines) == 0 {
			return "", false
		}
		payload := strings.Join(a.dataLines, "\n")
		a.dataLines = a.dataLines[:0]
		return payload, true
	}
	if field, value, found := strings.Cut(line, ":"); found && field == "data" {
		a.dataLines = append(a.dataLines, strings.TrimPrefix(value, " "))
	}
	return "", false
}

func newSSEScanner(body io.Reader) *bufio.Scanner {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxEventBytes)
	return scanner
}

// eventReader turns one SSE body into agentapi events for one session.
type eventReader struct {
	sessionID string
	// toolNames maps call IDs to the tool name seen on
	// session.tool.input.started, so later tool events can carry it.
	toolNames map[string]string
	usage     usageTracker
	out       chan<- agentapi.Event
}

// read dispatches frames until the body ends, ctx is cancelled, or a frame is
// malformed. A failure emits one error event.
func (r *eventReader) read(ctx context.Context, body io.Reader) {
	scanner := newSSEScanner(body)
	var assembler sseLineAssembler
	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		payload, complete := assembler.line(scanner.Text())
		if complete && !r.dispatch(ctx, payload) {
			return
		}
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		r.emitError(ctx, fmt.Sprintf("opencode: event stream: %v", err))
	}
}

// dispatch handles one frame payload and reports whether to keep reading.
func (r *eventReader) dispatch(ctx context.Context, payload string) bool {
	envelope, err := parseEnvelope([]byte(payload))
	if err != nil {
		r.emitError(ctx, fmt.Sprintf("invalid event payload: %v", err))
		return false
	}
	if dataSessionID(envelope) != r.sessionID {
		return true
	}
	if envelope.Type == eventToolInputStarted {
		var data struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			r.emitError(ctx, fmt.Sprintf("invalid %s event payload: %v", envelope.Type, err))
			return false
		}
		r.rememberTool(data.ID, data.Name)
		return true
	}
	if r.usage.observe(envelope) {
		return true
	}
	event, ok, err := mapEnvelope(envelope)
	if err != nil {
		r.emitError(ctx, fmt.Sprintf("invalid %s event payload: %v", envelope.Type, err))
		return false
	}
	if !ok {
		return true
	}
	switch {
	case event.Kind == agentapi.EventToolCall || event.Kind == agentapi.EventToolResult:
		event.Tool = r.toolNames[event.CallID]
	case event.Terminal():
		event.Usage = slices.Clone(r.usage.usage)
	}
	select {
	case r.out <- event:
		return true
	case <-ctx.Done():
		return false
	}
}

func (r *eventReader) rememberTool(callID, name string) {
	if callID == "" || name == "" {
		return
	}
	if r.toolNames == nil {
		r.toolNames = map[string]string{}
	}
	if _, ok := r.toolNames[callID]; !ok {
		r.toolNames[callID] = name
	}
}

// emitError sends a terminal error event.
func (r *eventReader) emitError(ctx context.Context, text string) {
	select {
	case r.out <- agentapi.Event{
		Kind: agentapi.EventError,
		Text: text,
		Time: time.Now(),
	}:
	case <-ctx.Done():
	}
}

func doJSON(ctx context.Context, hc *http.Client, method, path string, body, out any) error {
	var requestBody io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		requestBody = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, (&url.URL{Path: path}).String(), requestBody)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Accept", "application/json")
	return send(hc, request, out)
}

// send performs request and decodes a 2xx JSON response into out, or drains
// it when out is nil. Reads are bounded so a broken server cannot exhaust
// memory.
func send(hc *http.Client, request *http.Request, out any) error {
	response, err := hc.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if !isOK(response) {
		return responseError(response)
	}
	body := io.LimitReader(response.Body, maxResponseBytes)
	if out == nil {
		_, _ = io.Copy(io.Discard, body)
		return nil
	}
	if err := json.NewDecoder(body).Decode(out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// httpStatusError is a non-2xx response with a bounded body excerpt.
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

func isNotFound(err error) bool {
	se, ok := errors.AsType[*httpStatusError](err)
	return ok && se.status == http.StatusNotFound
}

func isOK(response *http.Response) bool {
	return response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices
}

func responseError(response *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(response.Body, maxErrorBody))
	return &httpStatusError{status: response.StatusCode, message: strings.TrimSpace(string(body))}
}
