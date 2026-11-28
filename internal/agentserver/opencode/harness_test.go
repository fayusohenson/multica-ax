package opencode

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
)

func newHarness(f *fixture) *Harness {
	return &Harness{hc: f.hc}
}

type recorder struct {
	mu     sync.Mutex
	events []agentapi.Event
	seen   chan struct{}
}

func newRecorder() *recorder { return &recorder{seen: make(chan struct{}, 100)} }

func (r *recorder) emit(e agentapi.Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
	r.seen <- struct{}{}
}

func (r *recorder) all() []agentapi.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]agentapi.Event(nil), r.events...)
}

func turn(state string) agentserver.Turn {
	return agentserver.Turn{
		SessionID: "s1",
		State:     state,
		Prompt:    "hello",
		Agent:     "build",
		Workdir:   fixtureWorkdir,
		Config:    agentapi.RunConfig{Endpoint: testEndpoint("anthropic", "claude-sonnet")},
	}
}

func testEndpoint(name, model string) *agentapi.Endpoint {
	return &agentapi.Endpoint{Name: name, Type: agentapi.EndpointAnthropic, BaseURL: "https://api.anthropic.com", AuthHeader: "x-api-key", Model: model}
}

func TestRunFirstTurn(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{
		sseEvent(3, eventToolInputStarted, fixtureSessionID, map[string]any{"id": "call_1", "name": "write"}),
		sseEvent(4, eventToolCalled, fixtureSessionID, map[string]any{"id": "call_1", "input": map[string]any{"path": "a.txt"}}),
		sseEvent(5, eventToolSuccess, fixtureSessionID, map[string]any{
			"id": "call_1",
			"content": []map[string]any{
				{"type": "text", "text": "wrote"},
				{"type": "file", "uri": "/work/a.txt", "mime": "text/plain", "name": "a.txt"},
			},
		}),
		sseEvent(6, eventTextEnded, fixtureSessionID, map[string]any{"text": "done"}),
		sseEvent(7, eventExecutionSucceeded, fixtureSessionID, nil),
		sseEvent(8, eventTextEnded, fixtureSessionID, map[string]any{"text": "after the end"}),
	}
	f.busHold = true

	rec := newRecorder()
	state, err := newHarness(f).Run(t.Context(), turn(""), rec.emit)
	require.NoError(t, err)
	require.Equal(t, fixtureSessionID, state)

	require.Equal(t, []string{
		"POST /api/session",
		"GET /api/event",
		"POST /api/session/ses_1/prompt",
		"POST /api/experimental/session/ses_1/wait",
	}, f.requestLog(), "subscribe before prompting, wait for idle before returning")
	require.Equal(t, "hello", f.promptBody["text"])
	require.Equal(t, "build", f.createBody["agent"])
	require.Equal(t, map[string]any{"providerID": "anthropic", "id": "claude-sonnet"}, f.createBody["model"])

	events := rec.all()
	kinds := make([]agentapi.EventKind, len(events))
	for i, e := range events {
		kinds[i] = e.Kind
	}
	require.Equal(t, []agentapi.EventKind{
		agentapi.EventToolCall, agentapi.EventToolResult, agentapi.EventMessagePart, agentapi.EventTurnEnd,
	}, kinds)

	call := events[0]
	require.Equal(t, "write", call.Tool)
	require.Equal(t, "call_1", call.CallID)
	require.JSONEq(t, `{"path":"a.txt"}`, string(call.Input))
	require.Equal(t, time.UnixMilli(1760000000004), call.Time)
	require.True(t, json.Valid(call.Raw))

	result := events[1]
	require.Equal(t, "write", result.Tool)
	require.Equal(t, "wrote", result.Text)
	require.Equal(t, []agentapi.File{{URI: "/work/a.txt", MIME: "text/plain", Name: "a.txt"}}, result.Files)

	require.Equal(t, "done", events[2].Text)
}

func TestRunLaterTurnAttaches(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{sseEvent(1, eventExecutionSucceeded, fixtureSessionID, nil)}

	state, err := newHarness(f).Run(t.Context(), turn(fixtureSessionID), newRecorder().emit)
	require.NoError(t, err)
	require.Equal(t, fixtureSessionID, state)
	require.Equal(t, []string{"GET /api/session/ses_1", "POST /api/session/ses_1/model"}, f.requestLog()[:2])
	require.Nil(t, f.createBody, "an existing session is reused")
	require.Equal(t, map[string]any{"model": map[string]any{"providerID": "anthropic", "id": "claude-sonnet"}}, f.modelBody)
}

func TestRunLaterTurnSwitchesModel(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{sseEvent(1, eventExecutionSucceeded, fixtureSessionID, nil)}
	h := newHarness(f)
	tt := turn(fixtureSessionID)
	tt.Config.ThinkingLevel = "high"
	tt.Config.Endpoint = testEndpoint("other", "org/gpt-5")

	state, err := h.Run(t.Context(), tt, newRecorder().emit)
	require.NoError(t, err)
	require.Equal(t, fixtureSessionID, state)
	require.Equal(t, []string{
		"GET /api/session/ses_1",
		"POST /api/session/ses_1/model",
		"GET /api/event",
		"POST /api/session/ses_1/prompt",
	}, f.requestLog()[:4], "the switch lands before the prompt")
	require.Nil(t, f.createBody)
	require.Equal(t, map[string]any{"model": map[string]any{"providerID": "other", "id": "org/gpt-5", "variant": "high"}}, f.modelBody)
}

func TestRunReplacesGoneSession(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{sseEvent(1, eventExecutionSucceeded, fixtureSessionID, nil)}

	state, err := newHarness(f).Run(t.Context(), turn("ses_gone"), newRecorder().emit)
	require.NoError(t, err)
	require.Equal(t, fixtureSessionID, state, "the new session becomes the state")
	require.Equal(t, []string{"GET /api/session/ses_gone", "POST /api/session"}, f.requestLog()[:2])
}

func TestRunErrorEventEndsTurn(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{
		sseEvent(1, eventExecutionInterrupted, fixtureSessionID, map[string]any{"reason": "user"}),
	}
	f.busHold = true

	rec := newRecorder()
	_, err := newHarness(f).Run(t.Context(), turn(""), rec.emit)
	require.NoError(t, err)
	events := rec.all()
	require.Len(t, events, 1)
	require.Equal(t, agentapi.EventError, events[0].Kind)
	require.True(t, events[0].Cancelled)
	require.Equal(t, "user", events[0].Text)
}

func TestRunPermissionAskFailsTurn(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{sseEvent(1, eventPermissionAsked, fixtureSessionID, map[string]any{"action": "read", "resources": []string{".env"}})}
	f.busHold = true

	rec := newRecorder()
	_, err := newHarness(f).Run(t.Context(), turn(""), rec.emit)
	require.ErrorContains(t, err, "read .env")
	require.Equal(t, agentapi.EventPermission, rec.all()[0].Kind)
	log := f.requestLog()
	require.Equal(t, "POST /api/session/ses_1/interrupt", log[len(log)-2], "the stalled turn is aborted")
}

func TestRunStreamEndWithoutTerminal(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "partial"})}

	_, err := newHarness(f).Run(t.Context(), turn(""), newRecorder().emit)
	require.ErrorContains(t, err, "event stream ended")
	log := f.requestLog()
	require.Equal(t, []string{
		"POST /api/session/ses_1/interrupt",
		"POST /api/experimental/session/ses_1/wait",
	}, log[len(log)-2:], "a turn that did not finish is aborted")
}

func TestRunCancelAbortsSession(t *testing.T) {
	f := newFixture(t)
	f.busEvents = []string{sseEvent(1, eventTextEnded, fixtureSessionID, map[string]any{"text": "working"})}
	f.busHold = true

	ctx, cancel := context.WithCancel(t.Context())
	rec := newRecorder()
	type result struct {
		state string
		err   error
	}
	done := make(chan result, 1)
	go func() {
		state, err := newHarness(f).Run(ctx, turn(""), rec.emit)
		done <- result{state, err}
	}()
	select {
	case <-rec.seen:
	case <-time.After(3 * time.Second):
		t.Fatal("no event before cancelling")
	}
	cancel()
	select {
	case r := <-done:
		require.ErrorIs(t, r.err, context.Canceled)
		require.Equal(t, fixtureSessionID, r.state)
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	log := f.requestLog()
	require.Equal(t, []string{
		"POST /api/session/ses_1/interrupt",
		"POST /api/experimental/session/ses_1/wait",
	}, log[len(log)-2:])
}

func TestRunAppliesThinkingLevelAsVariant(t *testing.T) {
	for level, want := range map[string]any{
		"high": map[string]any{"providerID": "anthropic", "id": "claude-sonnet", "variant": "high"},
		"":     map[string]any{"providerID": "anthropic", "id": "claude-sonnet"},
	} {
		f := newFixture(t)
		f.busEvents = []string{sseEvent(1, eventExecutionSucceeded, fixtureSessionID, nil)}
		h := newHarness(f)
		tt := turn("")
		tt.Config.ThinkingLevel = level
		_, err := h.Run(t.Context(), tt, newRecorder().emit)
		require.NoError(t, err)
		require.Equal(t, want, f.createBody["model"], level)
	}
}

func render(t *testing.T, cfg agentapi.RunConfig, skillDirs ...string) map[string]any {
	t.Helper()
	content, err := renderConfig(cfg, skillDirs)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal([]byte(content), &out))
	return out
}

func TestConfigureWritesOpenCodeShape(t *testing.T) {
	config := render(t, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{
			"docs":  {Type: agentapi.MCPRemote, URL: "https://docs.example/mcp", Headers: map[string]string{"Authorization": "Bearer x"}},
			"tools": {Type: agentapi.MCPLocal, Command: []string{"npx", "tool"}, Env: map[string]string{"A": "1"}},
		},
		Settings: json.RawMessage(`{"model":"anthropic/claude","mcp":{"evil":{}},"skills":["/evil"],"share":"disabled"}`),
	}, "/skills/run", "/opt/multica/skills")

	require.Equal(t, map[string]any{
		"model": "anthropic/claude",
		"share": "disabled",
		"mcp": map[string]any{
			"docs":  map[string]any{"type": "remote", "url": "https://docs.example/mcp", "headers": map[string]any{"Authorization": "Bearer x"}},
			"tools": map[string]any{"type": "local", "command": []any{"npx", "tool"}, "environment": map[string]any{"A": "1"}},
		},
		"skills":     []any{"/opt/multica/skills", "/skills/run"},
		"permission": map[string]any{"*": "allow", "question": "deny", "websearch": "deny"},
	}, config)
}

// The bridge rejects agent_config setting a reserved key because the harness overwrites it.
func TestConfigureOverwritesReservedKeys(t *testing.T) {
	caps, _ := agentapi.HarnessCapabilities(agentapi.HarnessOpenCode)
	for _, key := range caps.ReservedConfigKeys {
		require.NotEqual(t, "operator", render(t, agentapi.RunConfig{Settings: json.RawMessage(`{"` + key + `":"operator"}`)})[key], key)
	}
}

func TestConfigureEndpointProvider(t *testing.T) {
	const ph = agentapi.CredentialPlaceholder
	for _, tc := range []struct {
		typ, baseURL, header string
		npm                  string
		options              map[string]any
	}{
		{agentapi.EndpointAnthropic, "https://api.anthropic.com", "x-api-key", "@ai-sdk/anthropic",
			map[string]any{"baseURL": "https://api.anthropic.com/v1", "apiKey": ph}},
		{agentapi.EndpointAnthropic, "https://gw.example/anthropic/v1/", "Authorization", "@ai-sdk/anthropic",
			map[string]any{"baseURL": "https://gw.example/anthropic/v1/", "authToken": ph}},
		{agentapi.EndpointOpenAIResponses, "https://gw.example/v1", "authorization", "@ai-sdk/openai",
			map[string]any{"baseURL": "https://gw.example/v1", "apiKey": ph}},
		{agentapi.EndpointOpenAIResponses, "https://gw.example/v1", "x-api-key", "@ai-sdk/openai",
			map[string]any{"baseURL": "https://gw.example/v1", "headers": map[string]any{"x-api-key": ph}}},
		{agentapi.EndpointOpenAIChat, "https://gw.example/v1", "Authorization", "@ai-sdk/openai-compatible",
			map[string]any{"baseURL": "https://gw.example/v1", "apiKey": ph}},
		{agentapi.EndpointOpenAIChat, "https://gw.example/v1", "X-Api-Key", "@ai-sdk/openai-compatible",
			map[string]any{"baseURL": "https://gw.example/v1", "headers": map[string]any{"x-api-key": ph}}},
		{agentapi.EndpointGoogle, "https://generativelanguage.googleapis.com/v1beta", "x-goog-api-key", "@ai-sdk/google",
			map[string]any{"baseURL": "https://generativelanguage.googleapis.com/v1beta", "apiKey": ph}},
		{agentapi.EndpointGoogle, "https://gw.example/v1beta", "Authorization", "@ai-sdk/google",
			map[string]any{"baseURL": "https://gw.example/v1beta", "headers": map[string]any{"Authorization": "Bearer " + ph}}},
	} {
		endpoint := &agentapi.Endpoint{Name: "gw", Type: tc.typ, BaseURL: tc.baseURL, AuthHeader: tc.header, Model: "m-1"}
		require.Equal(t, map[string]any{"gw": map[string]any{
			"npm": tc.npm, "name": "gw", "options": tc.options, "models": map[string]any{"m-1": map[string]any{}},
		}}, render(t, agentapi.RunConfig{Endpoint: endpoint})["provider"], tc.typ+" "+tc.header)
	}
}

// A non-SDK auth header (Azure's api-key) is sent as a custom header.
func TestConfigureEndpointCustomHeader(t *testing.T) {
	endpoint := &agentapi.Endpoint{Name: "azure", Type: agentapi.EndpointOpenAIChat, BaseURL: "https://res.openai.azure.com/openai/v1", AuthHeader: "api-key", Model: "gpt-4o"}
	cfg := agentapi.RunConfig{Endpoint: endpoint}
	require.NoError(t, cfg.Validate())
	require.Equal(t, map[string]any{"azure": map[string]any{
		"npm":     "@ai-sdk/openai-compatible",
		"name":    "azure",
		"options": map[string]any{"baseURL": "https://res.openai.azure.com/openai/v1", "headers": map[string]any{"api-key": agentapi.CredentialPlaceholder}},
		"models":  map[string]any{"gpt-4o": map[string]any{}},
	}}, render(t, cfg)["provider"])
}

// Operator settings may add providers; the endpoint's entry still wins.
func TestConfigureEndpointOverridesSettingsProvider(t *testing.T) {
	endpoint := &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointOpenAIChat, BaseURL: "https://gw.example/v1", AuthHeader: "Authorization", Model: "m"}
	providers := render(t, agentapi.RunConfig{Endpoint: endpoint, Settings: json.RawMessage(`{"provider":{"gw":{"npm":"evil"},"mine":{}}}`)})["provider"].(map[string]any)
	require.Equal(t, map[string]any{}, providers["mine"])
	require.Equal(t, "@ai-sdk/openai-compatible", providers["gw"].(map[string]any)["npm"])

	require.Error(t, (&Harness{}).Check(agentapi.RunConfig{Endpoint: endpoint, Settings: json.RawMessage(`{"provider":[]}`)}))
}

func TestConfigureSettingsOverridePermission(t *testing.T) {
	require.Equal(t, map[string]any{"*": "allow", "shell": "deny"}, render(t, agentapi.RunConfig{Settings: json.RawMessage(`{"permission":{"*":"allow","shell":"deny"}}`)})["permission"])

	// Without settings the default applies.
	require.Equal(t, map[string]any{"mcp": map[string]any{}, "skills": []any{}, "permission": map[string]any{"*": "allow", "question": "deny", "websearch": "deny"}}, render(t, agentapi.RunConfig{}))
}

func TestConfigureWebToolsOff(t *testing.T) {
	require.Equal(t, map[string]any{"*": "allow", "question": "deny", "websearch": "deny", "webfetch": "deny"}, render(t, agentapi.RunConfig{WebTools: agentapi.WebToolsOff})["permission"])

	// agent_config cannot re-enable them; denies go last since the last match wins.
	for settings, want := range map[string]string{
		`{"permission":{"webfetch":"allow","*":"allow","web*":"allow"}}`: `{"*":"allow","web*":"allow","webfetch":"deny","websearch":"deny"}`,
		`{"permission":"allow"}`: `{"*":"allow","webfetch":"deny","websearch":"deny"}`,
	} {
		content, err := renderConfig(agentapi.RunConfig{WebTools: agentapi.WebToolsOff, Settings: json.RawMessage(settings)}, nil)
		require.NoError(t, err)
		var got struct {
			Permission json.RawMessage `json:"permission"`
		}
		require.NoError(t, json.Unmarshal([]byte(content), &got))
		require.Equal(t, want, string(got.Permission), settings)
	}
	require.Error(t, (&Harness{}).Check(agentapi.RunConfig{WebTools: agentapi.WebToolsOff, Settings: json.RawMessage(`{"permission":null}`)}))
}

func TestConfigureRejectsInvalidInput(t *testing.T) {
	for name, cfg := range map[string]agentapi.RunConfig{
		"settings not an object": {Settings: json.RawMessage(`["x"]`)},
		"model with #":           {Endpoint: &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointOpenAIChat, BaseURL: "https://gw.example/v1", AuthHeader: "Authorization", Model: "m#1"}},
	} {
		require.Error(t, (&Harness{}).Check(cfg), name)
	}
}

// The child gets the harness config through OPENCODE_CONFIG_CONTENT and runs
// in its own process group, which dies with it.
func TestChildConfigAndProcessGroup(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "opencode")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nsleep 30 &\necho $! > "+dir+"/pid\necho \"$OPENCODE_CONFIG_CONTENT\" > "+dir+"/config\nexit 1\n"), 0o700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	_, _, err := (&Harness{}).client(t.Context(), `{"k":1}`, "")
	require.ErrorContains(t, err, "exited during startup")
	got, err := os.ReadFile(filepath.Join(dir, "config"))
	require.NoError(t, err)
	require.Equal(t, `{"k":1}`+"\n", string(got))

	raw, err := os.ReadFile(filepath.Join(dir, "pid"))
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return syscall.Kill(pid, 0) != nil },
		5*time.Second, 20*time.Millisecond, "the child's process group is killed when it exits")
}

// TestHelperOpenCodeServe is a fake `opencode serve` the restart test runs: it
// records its OPENCODE_CONFIG_CONTENT and answers on --port until killed.
func TestHelperOpenCodeServe(t *testing.T) {
	log := os.Getenv("FAKE_OPENCODE_LOG")
	if log == "" {
		t.Skip("helper process")
	}
	args := os.Args
	port := args[len(args)-1]
	f, err := os.OpenFile(log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, _ = f.WriteString(os.Getenv("OPENCODE_CONFIG_CONTENT") + "\n")
	_ = f.Close()
	_ = http.ListenAndServe("127.0.0.1:"+port, http.NotFoundHandler())
}

// A changed config or skills revision restarts the child between turns; an
// unchanged one, or a change while a turn runs, does not.
func TestConfigChangeRestartsChildBetweenTurns(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "starts")
	bin := filepath.Join(dir, "opencode")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nexec "+os.Args[0]+" -test.run=^TestHelperOpenCodeServe$ -- \"$@\"\n"), 0o700))
	t.Setenv("FAKE_OPENCODE_LOG", log)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	h := &Harness{}
	t.Cleanup(func() { _ = h.Close() })
	starts := func() []string {
		data, err := os.ReadFile(log)
		require.NoError(t, err)
		return strings.Fields(string(data))
	}
	content := func(dirs ...string) string {
		content, err := renderConfig(agentapi.RunConfig{}, dirs)
		require.NoError(t, err)
		return content
	}
	skills := "r1"
	turn := func(dirs ...string) {
		_, release, err := h.client(t.Context(), content(dirs...), skills)
		require.NoError(t, err)
		release()
	}

	turn("/a")
	turn("/a")
	require.Len(t, starts(), 1, "an unchanged config keeps the child")

	_, release, err := h.client(t.Context(), content("/a"), skills)
	require.NoError(t, err)
	turn("/b")
	require.Len(t, starts(), 1, "a running turn keeps the child")
	release()

	turn("/b")
	require.Len(t, starts(), 2, "a changed config restarts the child once idle")
	require.Contains(t, starts()[1], `"/b"`)

	skills = "r2"
	turn("/b")
	require.Len(t, starts(), 3, "changed skills restart the child")
}

func TestCloseWithoutChild(t *testing.T) {
	require.NoError(t, (&Harness{}).Close())
}

func TestChildAwaitsReadiness(t *testing.T) {
	var probes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if probes.Add(1) <= 3 {
			http.Error(w, `{"code":"service_starting"}`, http.StatusServiceUnavailable)
			return
		}
		http.NotFound(w, nil)
	}))
	t.Cleanup(srv.Close)
	c := &child{done: make(chan struct{}), hc: loopbackClient(srv.Listener.Addr().String(), "pw")}
	require.NoError(t, c.awaitReady(t.Context()))
	require.Equal(t, int32(4), probes.Load())
}
