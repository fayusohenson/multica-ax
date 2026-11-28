// Package opencode is an agentserver.Harness for OpenCode. It runs one
// `opencode serve` child on a loopback port and drives it over the OpenCode V2
// HTTP API; the OpenCode session ID is the harness state. The turn's run
// config reaches the child through OPENCODE_CONFIG_CONTENT, which OpenCode
// layers above the workdir's own opencode.json, so nothing is written there.
package opencode

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
)

const (
	// startTimeout bounds how long the child gets to accept connections.
	startTimeout = 30 * time.Second
	// stopGrace is how long the child gets to exit after SIGTERM.
	stopGrace = 10 * time.Second
	// settleTimeout bounds the abort and idle wait that end a turn.
	settleTimeout = 30 * time.Second
	// serverUser is the Basic-auth user `opencode serve` expects by default.
	serverUser = "opencode"
)

// Harness runs OpenCode turns. It must not be copied after first use.
type Harness struct {
	mu    sync.Mutex
	child *child
	// turns counts the turns running on child, which is restarted with a new
	// config only when none is.
	turns int
	// hc, when set, replaces the child process (tests).
	hc *http.Client
}

// Check implements agentserver.Harness.
func (*Harness) Check(cfg agentapi.RunConfig) error {
	_, err := renderConfig(cfg, nil)
	return err
}

// renderConfig renders cfg as OPENCODE_CONFIG_CONTENT. Settings replace
// top-level keys; "mcp", "skills" and the endpoint's provider entry are
// written last so they always reflect cfg.
func renderConfig(cfg agentapi.RunConfig, skillDirs []string) (string, error) {
	current := map[string]json.RawMessage{}
	// Nobody can answer a permission prompt or a question form in a headless
	// turn, so both would stall it; the task itself is the sandbox. websearch
	// asks for a provider in a form, then calls a third-party search API that
	// egress denies. The operator's settings may still override this.
	current["permission"] = json.RawMessage(`{"*":"allow","question":"deny","websearch":"deny"}`)
	if len(cfg.Settings) > 0 {
		var settings map[string]json.RawMessage
		if err := json.Unmarshal(cfg.Settings, &settings); err != nil {
			return "", fmt.Errorf("opencode: settings must be a JSON object: %w", err)
		}
		maps.Copy(current, settings)
	}
	if cfg.WebTools == agentapi.WebToolsOff {
		// Also covers fetch() in the execute (code mode) tool.
		permission, err := denyWebTools(current["permission"])
		if err != nil {
			return "", err
		}
		current["permission"] = permission
	}

	if cfg.Endpoint != nil {
		provider, err := withEndpoint(current["provider"], cfg.Endpoint)
		if err != nil {
			return "", err
		}
		current["provider"] = provider
	}

	servers := make(map[string]mcpServer, len(cfg.MCPServers))
	for name, server := range cfg.MCPServers {
		switch server.Type {
		case agentapi.MCPRemote:
			servers[name] = mcpServer{Type: "remote", URL: server.URL, Headers: server.Headers}
		case agentapi.MCPLocal:
			servers[name] = mcpServer{Type: "local", Command: server.Command, Environment: server.Env}
		}
	}
	// A later skills entry wins a name collision in OpenCode.
	skills := append([]string{}, skillDirs...)
	slices.Reverse(skills)
	for key, value := range map[string]any{"mcp": servers, "skills": skills} {
		encoded, err := json.Marshal(value)
		if err != nil {
			return "", fmt.Errorf("opencode: encode %s: %w", key, err)
		}
		current[key] = encoded
	}

	encoded, err := json.Marshal(current)
	if err != nil {
		return "", fmt.Errorf("opencode: encode config: %w", err)
	}
	return string(encoded), nil
}

// endpointPackages maps an endpoint type to its AI SDK package, which sends
// apiKey in the type's agentapi.DefaultAuthHeader.
var endpointPackages = map[string]string{
	agentapi.EndpointAnthropic:       "@ai-sdk/anthropic",
	agentapi.EndpointOpenAIResponses: "@ai-sdk/openai",
	agentapi.EndpointOpenAIChat:      "@ai-sdk/openai-compatible",
	agentapi.EndpointGoogle:          "@ai-sdk/google",
}

// withEndpoint sets provider.<e.Name>, keeping the other providers.
func withEndpoint(providers json.RawMessage, e *agentapi.Endpoint) (json.RawMessage, error) {
	npm, ok := endpointPackages[e.Type]
	if !ok {
		return nil, fmt.Errorf("opencode: endpoint %q has unknown type %q", e.Name, e.Type)
	}
	if caps, _ := agentapi.HarnessCapabilities(agentapi.HarnessOpenCode); !caps.AcceptsModelID(e.Model) {
		return nil, fmt.Errorf("opencode: endpoint %q model %q must not contain '#', OpenCode's variant separator", e.Name, e.Model)
	}
	current := map[string]json.RawMessage{}
	if len(providers) > 0 {
		if err := json.Unmarshal(providers, &current); err != nil || current == nil {
			return nil, errors.New("opencode: provider must be a JSON object")
		}
	}
	baseURL := e.BaseURL
	if e.Type == agentapi.EndpointAnthropic && !strings.HasSuffix(strings.TrimRight(baseURL, "/"), "/v1") {
		// The SDK's base includes /v1; the endpoint's is ANTHROPIC_BASE_URL's.
		baseURL = strings.TrimRight(baseURL, "/") + "/v1"
	}
	options := map[string]any{"baseURL": baseURL, "apiKey": agentapi.CredentialPlaceholder}
	switch {
	case strings.EqualFold(e.AuthHeader, agentapi.DefaultAuthHeader(e.Type)):
	case e.Type == agentapi.EndpointAnthropic && strings.EqualFold(e.AuthHeader, "Authorization"):
		// authToken replaces x-api-key with a bearer header.
		delete(options, "apiKey")
		options["authToken"] = agentapi.CredentialPlaceholder
	default:
		header, value := strings.ToLower(e.AuthHeader), agentapi.CredentialPlaceholder
		if header == "authorization" {
			header, value = "Authorization", "Bearer "+value
		}
		options["headers"] = map[string]string{header: value}
		// Without a key OpenCode drops the SDK's own auth header.
		delete(options, "apiKey")
	}
	block, err := json.Marshal(map[string]any{
		"npm":     npm,
		"name":    e.Name,
		"options": options,
		"models":  map[string]any{e.Model: map[string]any{}},
	})
	if err != nil {
		return nil, fmt.Errorf("opencode: encode provider %s: %w", e.Name, err)
	}
	current[e.Name] = block
	return json.Marshal(current)
}

// denyWebTools appends webfetch and websearch denies to an OpenCode permission
// value. Rules are last-match-wins in key order, so the order is preserved and
// a string value becomes {"*": value} first.
func denyWebTools(permission json.RawMessage) (json.RawMessage, error) {
	var action string
	if bytes.HasPrefix(permission, []byte{'"'}) && json.Unmarshal(permission, &action) == nil {
		permission, _ = json.Marshal(map[string]string{"*": action})
	}
	invalid := errors.New("opencode: settings.permission must be a string or JSON object")
	dec := json.NewDecoder(bytes.NewReader(permission))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, invalid
	}
	out := []byte{'{'}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, invalid
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, invalid
		}
		if key := tok.(string); key != "webfetch" && key != "websearch" {
			k, _ := json.Marshal(key)
			out = append(append(append(append(out, k...), ':'), value...), ',')
		}
	}
	return append(out, `"webfetch":"deny","websearch":"deny"}`...), nil
}

// mcpServer is OpenCode's MCP server entry.
type mcpServer struct {
	Type        string            `json:"type"`
	URL         string            `json:"url,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
	Command     []string          `json:"command,omitempty"`
	Environment map[string]string `json:"environment,omitempty"`
}

// Run implements agentserver.Harness.
func (h *Harness) Run(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error) {
	content, err := renderConfig(t.Config, t.SkillDirs)
	if err != nil {
		return t.State, err
	}
	hc, release, err := h.client(ctx, content, t.SkillsRevision)
	if err != nil {
		return t.State, err
	}
	defer release()
	sess, err := h.session(ctx, hc, t)
	if err != nil {
		return t.State, err
	}
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	events, err := sess.events(streamCtx)
	if err != nil {
		return sess.id, err
	}
	// The next prompt is rejected while OpenCode still runs this one, so a
	// turn only returns once the session is idle. The stream is stopped first
	// so its reader does not sit blocked on an unread event meanwhile.
	succeeded := false
	defer func() {
		stopStream()
		h.settle(ctx, sess, !succeeded)
	}()
	if _, err := sess.sendPrompt(ctx, t.Prompt); err != nil {
		return sess.id, err
	}

	for event := range events {
		emit(event)
		if event.Kind == agentapi.EventPermission {
			return sess.id, fmt.Errorf("opencode asked for permission (%s) and a headless turn cannot answer; allow it in agent_config", event.Text)
		}
		if event.Terminal() {
			succeeded = event.Kind == agentapi.EventTurnEnd
			return sess.id, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return sess.id, err
	}
	return sess.id, errors.New("opencode: event stream ended before the turn finished")
}

// session creates the turn's OpenCode session on the first turn and attaches
// to it afterwards on the turn's model, starting over when OpenCode lost it.
func (h *Harness) session(ctx context.Context, hc *http.Client, t agentserver.Turn) (*session, error) {
	model := cliModel(t.Config)
	if t.State != "" {
		sess, err := attach(ctx, hc, t.State)
		switch {
		case err == nil && model != "":
			return sess, sess.switchModel(ctx, model)
		case !errors.Is(err, errSessionGone):
			return sess, err
		}
		slog.Warn("opencode session is gone; starting a new one", "session", t.SessionID, "opencode_session", t.State)
	}
	return createSession(ctx, hc, t.Workdir, model, t.Agent)
}

// cliModel is "endpoint/model", the provider being keyed by endpoint name,
// plus the thinking level as OpenCode's #variant, which it only reads off a
// model reference.
func cliModel(cfg agentapi.RunConfig) string {
	e := cfg.Endpoint
	if e == nil {
		return ""
	}
	model := e.Name + "/" + e.Model
	if cfg.ThinkingLevel != "" {
		model += "#" + cfg.ThinkingLevel
	}
	return model
}

// settle optionally aborts the session, then waits for it to go idle. Both
// steps outlive ctx. Aborting covers cancellation and a broken event stream;
// on a session that already stopped it is a no-op.
func (h *Harness) settle(ctx context.Context, sess *session, abort bool) {
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	if abort {
		if err := sess.abort(settleCtx); err != nil {
			slog.Warn("abort opencode session", "opencode_session", sess.id, "error", err)
		}
	}
	if err := sess.waitIdle(settleCtx); err != nil {
		slog.Warn("wait for opencode to go idle", "opencode_session", sess.id, "error", err)
	}
}

// Close stops the OpenCode child, if one is running.
func (h *Harness) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.child == nil {
		return nil
	}
	err := h.child.stop()
	h.child = nil
	return err
}

// client returns a client for an OpenCode server running content and a func
// that ends the caller's turn on it. It starts the child when there is none or
// the previous one died, and restarts it between turns when content or the
// skills changed, so no turn depends on OpenCode's file watcher.
func (h *Harness) client(ctx context.Context, content, skills string) (*http.Client, func(), error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hc != nil {
		return h.hc, func() {}, nil
	}
	if h.child != nil && !h.child.exited() && (h.child.content != content || h.child.skills != skills) {
		if h.turns > 0 {
			// shortcut: a turn on another session keeps the old config until the child is idle; queue the restart if sessions ever run concurrently.
			slog.Warn("opencode config changed while a turn is running; restarting later")
		} else if err := h.child.stop(); err != nil {
			slog.Warn("stop opencode server for a config change", "error", err)
		}
	}
	if h.child == nil || h.child.exited() {
		c, err := startChild(ctx, content)
		if err != nil {
			return nil, nil, err
		}
		c.skills = skills
		h.child = c
	}
	h.turns++
	return h.child.hc, h.release, nil
}

func (h *Harness) release() {
	h.mu.Lock()
	h.turns--
	h.mu.Unlock()
}

// child is one `opencode serve` process.
type child struct {
	cmd     *exec.Cmd
	done    chan struct{}
	hc      *http.Client
	content string // its OPENCODE_CONFIG_CONTENT
	skills  string // the skills revision it loaded
}

func startChild(ctx context.Context, content string) (*child, error) {
	port, err := freePort()
	if err != nil {
		return nil, fmt.Errorf("opencode: pick a port: %w", err)
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	password := rand.Text()
	cmd := exec.Command("opencode", "serve", "--hostname", "127.0.0.1", "--port", strconv.Itoa(port))
	cmd.Env = append(os.Environ(), "OPENCODE_SERVER_PASSWORD="+password, "OPENCODE_CONFIG_CONTENT="+content)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	// Its own process group, so stop reaches the tools and MCP servers it
	// spawned and nothing outlives it.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("opencode: start server: %w", err)
	}
	c := &child{cmd: cmd, done: make(chan struct{}), hc: loopbackClient(addr, password), content: content}
	go func() {
		_ = cmd.Wait()
		_ = agentserver.SignalGroup(cmd.Process, syscall.SIGKILL)
		close(c.done)
	}()
	if err := c.awaitReady(ctx); err != nil {
		_ = c.stop()
		return nil, err
	}
	return c, nil
}

// freePort asks the kernel for an unused loopback port. Another process may
// take it before the child binds; the child then exits and the next turn
// retries.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// awaitReady waits until the server answers requests: it listens before it
// is ready and answers 503 while it starts.
func (c *child) awaitReady(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	for {
		err := doJSON(ctx, c.hc, http.MethodGet, "/api/session/readiness-probe", nil, nil)
		if se, ok := errors.AsType[*httpStatusError](err); err == nil || ok && se.status != http.StatusServiceUnavailable {
			return nil
		}
		select {
		case <-c.done:
			return fmt.Errorf("opencode: server exited during startup: %v", c.cmd.ProcessState)
		case <-ctx.Done():
			return fmt.Errorf("opencode: server did not become ready: %w", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *child) exited() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *child) stop() error {
	if c.exited() {
		return nil
	}
	if err := agentserver.SignalGroup(c.cmd.Process, syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-c.done:
		return nil
	case <-time.After(stopGrace):
		_ = agentserver.SignalGroup(c.cmd.Process, syscall.SIGKILL)
		<-c.done
		return errors.New("opencode: server did not exit after SIGTERM; killed it")
	}
}

// loopbackClient resolves path-only requests against addr and authenticates
// them.
func loopbackClient(addr, password string) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	base := &url.URL{Scheme: "http", Host: addr}
	return &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL = base.ResolveReference(r.URL)
		r.Host = addr
		r.SetBasicAuth(serverUser, password)
		return transport.RoundTrip(r)
	})}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
