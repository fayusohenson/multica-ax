package opencode

import (
	"context"
	"encoding/json"
	"log/slog"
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
	return &Harness{Logger: slog.New(slog.DiscardHandler), hc: f.hc}
}

// recorder collects emitted events.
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
		Model:     "anthropic/claude-sonnet",
		Agent:     "build",
		Workdir:   fixtureWorkdir,
	}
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
	require.Equal(t, "GET /api/session/ses_1", f.requestLog()[0])
	require.Nil(t, f.createBody, "an existing session is reused")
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

func TestRunInvalidModel(t *testing.T) {
	f := newFixture(t)
	tt := turn("")
	tt.Model = "not-a-model"
	_, err := newHarness(f).Run(t.Context(), tt, newRecorder().emit)
	require.ErrorContains(t, err, "invalid model reference")
}

func TestRunAppliesThinkingLevelAsVariant(t *testing.T) {
	for model, want := range map[string]any{
		"anthropic/claude-sonnet":     map[string]any{"providerID": "anthropic", "id": "claude-sonnet", "variant": "high"},
		"anthropic/claude-sonnet#low": map[string]any{"providerID": "anthropic", "id": "claude-sonnet", "variant": "low"},
		"":                            nil,
	} {
		f := newFixture(t)
		f.busEvents = []string{sseEvent(1, eventExecutionSucceeded, fixtureSessionID, nil)}
		h := newHarness(f)
		require.NoError(t, h.Configure(t.Context(), fixtureWorkdir, agentapi.RunConfig{ThinkingLevel: "high"}))
		tt := turn("")
		tt.Model = model
		_, err := h.Run(t.Context(), tt, newRecorder().emit)
		require.NoError(t, err)
		require.Equal(t, want, f.createBody["model"], model)
	}
}

func readConfig(t *testing.T, h *Harness) map[string]any {
	t.Helper()
	var out map[string]any
	require.NoError(t, json.Unmarshal([]byte(h.content), &out))
	return out
}

func configHarness() *Harness { return &Harness{Logger: slog.New(slog.DiscardHandler)} }

func TestConfigureWritesOpenCodeShape(t *testing.T) {
	workdir := t.TempDir()
	h := configHarness()
	require.NoError(t, h.Configure(t.Context(), workdir, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{
			"docs":  {Type: "remote", URL: "https://docs.example/mcp", Headers: map[string]string{"Authorization": "Bearer x"}},
			"tools": {Type: "local", Command: []string{"npx", "tool"}, Env: map[string]string{"A": "1"}},
		},
		SkillDirs: []string{"/skills/run", "/opt/multica/skills"},
		Settings:  json.RawMessage(`{"model":"anthropic/claude","mcp":{"evil":{}},"skills":["/evil"],"share":"disabled"}`),
	}))

	require.Equal(t, map[string]any{
		"model": "anthropic/claude",
		"share": "disabled",
		"mcp": map[string]any{
			"docs":  map[string]any{"type": "remote", "url": "https://docs.example/mcp", "headers": map[string]any{"Authorization": "Bearer x"}},
			"tools": map[string]any{"type": "local", "command": []any{"npx", "tool"}, "environment": map[string]any{"A": "1"}},
		},
		"skills":     []any{"/skills/run", "/opt/multica/skills"},
		"permission": map[string]any{"*": "allow", "question": "deny", "websearch": "deny"},
	}, readConfig(t, h))
	entries, err := os.ReadDir(workdir)
	require.NoError(t, err)
	require.Empty(t, entries, "nothing is written into the workdir")
}

// The task's gateway content is the base; bridge-owned keys layer over it.
func TestConfigureLayersOverInheritedContent(t *testing.T) {
	t.Setenv("OPENCODE_CONFIG_CONTENT", `{"provider":{"gw":{}},"skills":["/inherited"]}`)
	h := configHarness()
	require.NoError(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{}))
	require.Equal(t, map[string]any{
		"provider":   map[string]any{"gw": map[string]any{}},
		"mcp":        map[string]any{},
		"skills":     []any{},
		"permission": map[string]any{"*": "allow", "question": "deny", "websearch": "deny"},
	}, readConfig(t, h))
}

func TestConfigureSettingsOverridePermission(t *testing.T) {
	h := configHarness()
	require.NoError(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{Settings: json.RawMessage(`{"permission":{"*":"allow","shell":"deny"}}`)}))
	require.Equal(t, map[string]any{"*": "allow", "shell": "deny"}, readConfig(t, h)["permission"])

	// The next run without settings restores the default.
	require.NoError(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{}))
	require.Equal(t, map[string]any{"mcp": map[string]any{}, "skills": []any{}, "permission": map[string]any{"*": "allow", "question": "deny", "websearch": "deny"}}, readConfig(t, h))
}

func TestConfigureWebToolsOff(t *testing.T) {
	h := configHarness()
	require.NoError(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{WebTools: agentapi.WebToolsOff}))
	require.Equal(t, map[string]any{"*": "allow", "question": "deny", "websearch": "deny", "webfetch": "deny"}, readConfig(t, h)["permission"])

	// agent_config cannot re-enable them; denies go last since the last match wins.
	for settings, want := range map[string]string{
		`{"permission":{"webfetch":"allow","*":"allow","web*":"allow"}}`: `{"*":"allow","web*":"allow","webfetch":"deny","websearch":"deny"}`,
		`{"permission":"allow"}`: `{"*":"allow","webfetch":"deny","websearch":"deny"}`,
	} {
		require.NoError(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{WebTools: agentapi.WebToolsOff, Settings: json.RawMessage(settings)}))
		var got struct {
			Permission json.RawMessage `json:"permission"`
		}
		require.NoError(t, json.Unmarshal([]byte(h.content), &got))
		require.Equal(t, want, string(got.Permission), settings)
	}
	require.Error(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{WebTools: agentapi.WebToolsOff, Settings: json.RawMessage(`{"permission":null}`)}))
}

func TestConfigureRejectsInvalidInput(t *testing.T) {
	for name, cfg := range map[string]agentapi.RunConfig{
		"settings not an object": {Settings: json.RawMessage(`["x"]`)},
		"unknown mcp type":       {MCPServers: map[string]agentapi.MCPServer{"x": {Type: "sse"}}},
		"local without command":  {MCPServers: map[string]agentapi.MCPServer{"x": {Type: "local"}}},
	} {
		h := configHarness()
		require.Error(t, h.Configure(t.Context(), "/w", cfg), name)
		require.Empty(t, h.content, name)
	}
}

// The child gets the harness config through OPENCODE_CONFIG_CONTENT and runs
// in its own process group, which dies with it.
func TestChildConfigAndProcessGroup(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "opencode")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nsleep 30 &\necho $! > "+dir+"/pid\necho \"$OPENCODE_CONFIG_CONTENT\" > "+dir+"/config\nexit 1\n"), 0o700))
	h := &Harness{Binary: bin, Logger: slog.New(slog.DiscardHandler)}

	_, _, err := h.client(t.Context())
	require.ErrorContains(t, err, "exited during startup")
	got, err := os.ReadFile(filepath.Join(dir, "config"))
	require.NoError(t, err)
	require.Equal(t, h.content+"\n", string(got), "a turn without Configure still gets the defaults")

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

// A changed config restarts the child between turns; an unchanged one, or a
// change while a turn runs, does not.
func TestConfigChangeRestartsChildBetweenTurns(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "starts")
	bin := filepath.Join(dir, "opencode")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nexec "+os.Args[0]+" -test.run=^TestHelperOpenCodeServe$ -- \"$@\"\n"), 0o700))
	t.Setenv("FAKE_OPENCODE_LOG", log)
	h := &Harness{Binary: bin, Logger: slog.New(slog.DiscardHandler)}
	t.Cleanup(func() { _ = h.Close() })
	starts := func() []string {
		data, err := os.ReadFile(log)
		require.NoError(t, err)
		return strings.Fields(string(data))
	}
	turn := func() {
		_, release, err := h.client(t.Context())
		require.NoError(t, err)
		release()
	}
	configure := func(dirs ...string) {
		require.NoError(t, h.Configure(t.Context(), "/w", agentapi.RunConfig{SkillDirs: dirs}))
	}

	configure("/a")
	turn()
	configure("/a")
	turn()
	require.Len(t, starts(), 1, "an unchanged config keeps the child")

	_, release, err := h.client(t.Context())
	require.NoError(t, err)
	configure("/b")
	turn()
	require.Len(t, starts(), 1, "a running turn keeps the child")
	release()

	turn()
	require.Len(t, starts(), 2, "a changed config restarts the child once idle")
	require.Contains(t, starts()[1], `"/b"`)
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
