package codex

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
)

// fakeCodex writes a script that records its argv, stdin and auth env,
// prints output and exits with code.

// modelConfig is a run config on testEndpoint serving model.
func modelConfig(model string) agentapi.RunConfig {
	e := testEndpoint
	e.Model = model
	return agentapi.RunConfig{Endpoint: &e}
}

func fakeCodex(t *testing.T, output string, code int) (bin, dir string) {
	t.Helper()
	dir = t.TempDir()
	outFile := filepath.Join(dir, "out")
	require.NoError(t, os.WriteFile(outFile, []byte(output), 0o600))
	bin = filepath.Join(dir, "codex")
	script := "#!/bin/sh\n" +
		`printf '%s\n' "$@" > ` + filepath.Join(dir, "args") + "\n" +
		`printf '%s\n%s\n' "$CODEX_HOME" "$CODEX_API_KEY" > ` + filepath.Join(dir, "env") + "\n" +
		"cat > " + filepath.Join(dir, "stdin") + "\n" +
		"cat " + outFile + "\n" +
		"echo 'some diagnostics' >&2\n" +
		"exit " + string(rune('0'+code)) + "\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	return bin, dir
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

var testEndpoint = agentapi.Endpoint{Name: "oai", Type: agentapi.EndpointOpenAIResponses, BaseURL: "https://api.openai.com/v1", AuthHeader: "Authorization", Model: "gpt-5"}

// newHarness puts bin first on PATH as codex.
func newHarness(t *testing.T, bin string) Harness {
	t.Helper()
	t.Setenv("PATH", filepath.Dir(bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	return Harness{StateDir: t.TempDir()}
}

func configure(h Harness, workdir string, cfg agentapi.RunConfig, skillDirs ...string) error {
	_, err := h.configure(workdir, cfg, skillDirs)
	return err
}

// run runs turn, on testEndpoint unless its config names one.
func run(t *testing.T, h Harness, turn agentserver.Turn) ([]agentapi.Event, string, error) {
	t.Helper()
	if turn.Config.Endpoint == nil {
		turn.Config.Endpoint = &testEndpoint
	}
	var events []agentapi.Event
	state, err := h.Run(context.Background(), turn, func(e agentapi.Event) { events = append(events, e) })
	return events, state, err
}

const successStream = `{"type":"thread.started","thread_id":"0199a213-81c0-7800-8aa1-bbab2a035a53"}
{"type":"turn.started"}
{"type":"item.completed","item":{"id":"item_0","type":"reasoning","text":"**Listing files**"}}
{"type":"item.started","item":{"id":"item_1","type":"command_execution","command":"bash -lc ls","aggregated_output":"","exit_code":null,"status":"in_progress"}}
not json
{"type":"item.completed","item":{"id":"item_1","type":"command_execution","command":"bash -lc ls","aggregated_output":"README.md\n","exit_code":0,"status":"completed"}}
{"type":"item.started","item":{"id":"item_2","type":"mcp_tool_call","server":"multica","tool":"get_issue","arguments":{"id":"MUL-1"},"result":null,"error":null,"status":"in_progress"}}
{"type":"item.completed","item":{"id":"item_2","type":"mcp_tool_call","server":"multica","tool":"get_issue","arguments":{"id":"MUL-1"},"result":{"content":[{"type":"text","text":"issue body"}],"structured_content":null},"error":null,"status":"completed"}}
{"type":"item.started","item":{"id":"item_3","type":"todo_list","items":[{"text":"look","completed":false}]}}
{"type":"item.updated","item":{"id":"item_3","type":"todo_list","items":[{"text":"look","completed":true}]}}
{"type":"item.completed","item":{"id":"item_4","type":"file_change","changes":[{"path":"/w/a.go","kind":"update"},{"path":"/w/b.go","kind":"add"}],"status":"completed"}}
{"type":"item.started","item":{"id":"ws_1","type":"web_search","query":"","action":{"type":"other"}}}
{"type":"item.completed","item":{"id":"ws_1","type":"web_search","query":"codex exec","action":{"type":"search","query":"codex exec"}}}
{"type":"item.completed","item":{"id":"item_6","type":"error","message":"model rerouted"}}
{"type":"item.completed","item":{"id":"item_7","type":"agent_message","text":"All done."}}
{"type":"turn.completed","usage":{"input_tokens":24763,"cached_input_tokens":24448,"cache_write_input_tokens":0,"output_tokens":122,"reasoning_output_tokens":64}}
`

func TestRunMapsJSONL(t *testing.T) {
	bin, dir := fakeCodex(t, successStream, 0)
	workdir := t.TempDir()
	h := newHarness(t, bin)
	events, state, err := run(t, h, agentserver.Turn{Prompt: "list files", Config: modelConfig("gpt-5.5-codex"), Workdir: workdir})
	require.NoError(t, err)
	require.Equal(t, "0199a213-81c0-7800-8aa1-bbab2a035a53", state)

	type summary struct {
		Kind   agentapi.EventKind
		Tool   string
		CallID string
		Text   string
	}
	got := make([]summary, 0, len(events))
	for _, e := range events {
		got = append(got, summary{e.Kind, e.Tool, e.CallID, e.Text})
		require.NotEmpty(t, e.Raw)
	}
	require.Equal(t, []summary{
		{agentapi.EventThinking, "", "", "**Listing files**"},
		{agentapi.EventToolCall, "shell", "item_1", "bash -lc ls"},
		{agentapi.EventToolResult, "", "item_1", "README.md\n"},
		{agentapi.EventToolCall, "mcp:multica/get_issue", "item_2", `{"id":"MUL-1"}`},
		{agentapi.EventToolResult, "", "item_2", "issue body"},
		{agentapi.EventToolCall, "apply_patch", "item_4", "update /w/a.go\nadd /w/b.go"},
		{agentapi.EventToolResult, "", "item_4", "update /w/a.go\nadd /w/b.go"},
		{agentapi.EventToolCall, "web_search", "ws_1", ""},
		{agentapi.EventToolResult, "", "ws_1", "codex exec"},
		{agentapi.EventMessagePart, "", "", "All done."},
		{agentapi.EventTurnEnd, "", "", ""},
	}, got)
	require.JSONEq(t, `{"command":"bash -lc ls"}`, string(events[1].Input))
	require.JSONEq(t, `{"id":"MUL-1"}`, string(events[3].Input))
	require.JSONEq(t, `{"type":"turn.completed","usage":{"input_tokens":24763,"cached_input_tokens":24448,"cache_write_input_tokens":0,"output_tokens":122,"reasoning_output_tokens":64}}`, string(events[10].Raw))
	require.Equal(t, []agentapi.Usage{{Model: "gpt-5.5-codex", InputTokens: 315, OutputTokens: 122, CacheReadTokens: 24448}}, events[10].Usage)

	require.Equal(t, []string{
		"exec", "--json", "--color", "never", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox",
		"-C", workdir, "-m", "gpt-5.5-codex", "-",
	}, readLines(t, filepath.Join(dir, "args")))
	stdin, err := os.ReadFile(filepath.Join(dir, "stdin"))
	require.NoError(t, err)
	require.Equal(t, "list files", string(stdin))
	require.Equal(t, []string{h.codexHome(workdir), agentapi.CredentialPlaceholder}, readLines(t, filepath.Join(dir, "env")))
	require.DirExists(t, h.codexHome(workdir))
}

func TestRunResumesThread(t *testing.T) {
	t.Setenv("CODEX_API_KEY", "real-key")
	bin, dir := fakeCodex(t, `{"type":"turn.completed","usage":{}}`+"\n", 0)
	workdir := t.TempDir()
	h := newHarness(t, bin)
	_, state, err := run(t, h, agentserver.Turn{Prompt: "x", State: "prev-thread", Workdir: workdir})
	require.NoError(t, err)
	require.Equal(t, "prev-thread", state)
	require.Equal(t, []string{
		"exec", "--json", "--color", "never", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox",
		"-C", workdir, "-m", "gpt-5", "resume", "prev-thread", "-",
	}, readLines(t, filepath.Join(dir, "args")))
	require.Equal(t, agentapi.CredentialPlaceholder, readLines(t, filepath.Join(dir, "env"))[1])
}

// Without a configured endpoint Codex would use its built-in provider.
func TestRunRequiresConfiguredEndpoint(t *testing.T) {
	bin, _ := fakeCodex(t, `{"type":"turn.completed","usage":{}}`+"\n", 0)
	h := newHarness(t, bin)
	_, err := h.Run(context.Background(), agentserver.Turn{Prompt: "x", Workdir: t.TempDir()}, func(agentapi.Event) {})
	require.ErrorContains(t, err, "names no model endpoint")
	require.ErrorContains(t, h.Check(agentapi.RunConfig{}), "names no model endpoint")
	require.ErrorContains(t, h.Check(agentapi.RunConfig{Endpoint: &testEndpoint, Settings: []byte(`{}`)}), "agent_config")
}

// exec's global -m reaches thread/resume as its model override.
func TestRunSwitchesModelOnResume(t *testing.T) {
	bin, dir := fakeCodex(t, `{"type":"turn.completed","usage":{}}`+"\n", 0)
	workdir := t.TempDir()
	h := newHarness(t, bin)
	endpoint := agentapi.Endpoint{Name: "other", Type: agentapi.EndpointOpenAIResponses, BaseURL: "https://other.example/v1", AuthHeader: "Authorization", Model: "gpt-5-mini"}
	_, state, err := run(t, h, agentserver.Turn{Prompt: "x", State: "prev-thread", Workdir: workdir, Config: agentapi.RunConfig{Endpoint: &endpoint}})
	require.NoError(t, err)
	require.Equal(t, "prev-thread", state)
	require.Equal(t, []string{
		"exec", "--json", "--color", "never", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox",
		"-C", workdir, "-m", "gpt-5-mini", "resume", "prev-thread", "-",
	}, readLines(t, filepath.Join(dir, "args")))
	config, err := os.ReadFile(filepath.Join(h.codexHome(workdir), configFile))
	require.NoError(t, err)
	require.Contains(t, string(config), `base_url = "https://other.example/v1"`)
}

// A thread Codex no longer has fails without output; the turn then starts a
// new thread instead of failing every later turn.
func TestRunStartsOverWhenResumeFails(t *testing.T) {
	bin, dir := fakeCodex(t, successStream, 0)
	script, err := os.ReadFile(bin)
	require.NoError(t, err)
	resumeFails := strings.Replace(string(script), "#!/bin/sh\n",
		"#!/bin/sh\ncase \" $* \" in *' resume '*) cat >/dev/null; echo 'Error: thread/resume: no rollout found' >&2; exit 1;; esac\n", 1)
	require.NoError(t, os.WriteFile(bin, []byte(resumeFails), 0o700))

	events, state, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", State: "gone", Workdir: t.TempDir()})
	require.NoError(t, err)
	require.Equal(t, "0199a213-81c0-7800-8aa1-bbab2a035a53", state)
	require.Equal(t, agentapi.EventTurnEnd, events[len(events)-1].Kind)
	require.NotContains(t, readLines(t, filepath.Join(dir, "args")), "resume")
}

func TestRunWritesTurnConfig(t *testing.T) {
	bin, _ := fakeCodex(t, `{"type":"turn.completed","usage":{}}`+"\n", 0)
	workdir := t.TempDir()
	h := newHarness(t, bin)
	_, _, err := run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir, Config: agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{"multica": {Type: agentapi.MCPRemote, URL: "https://mcp.example/mcp"}},
	}})
	require.NoError(t, err)
	config, err := os.ReadFile(filepath.Join(h.codexHome(workdir), "config.toml"))
	require.NoError(t, err)
	require.Contains(t, string(config), `[mcp_servers."multica"]`)
	require.Contains(t, string(config), `base_url = "https://api.openai.com/v1"`)
}

func TestRunErrors(t *testing.T) {
	tests := []struct {
		name   string
		output string
		code   int
		// wantEvent is the terminal event text the harness emits itself.
		wantEvent string
		wantErr   string
	}{
		{
			name: "turn failed",
			output: `{"type":"thread.started","thread_id":"t"}` + "\n" +
				`{"type":"error","message":"stream disconnected; retrying 1/5"}` + "\n" +
				`{"type":"turn.failed","error":{"message":"usage limit reached"}}` + "\n",
			code:      1,
			wantEvent: "usage limit reached",
		},
		{
			name:      "error without turn result",
			output:    `{"type":"error","message":"unexpected status 401 Unauthorized"}` + "\n",
			code:      1,
			wantEvent: "unexpected status 401 Unauthorized",
		},
		{
			name:    "exit without events",
			output:  `{"type":"thread.started","thread_id":"t"}` + "\n",
			code:    2,
			wantErr: "some diagnostics",
		},
		{
			name:    "clean exit without turn result",
			output:  "",
			code:    0,
			wantErr: "without completing the turn",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bin, _ := fakeCodex(t, tc.output, tc.code)
			events, _, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", Workdir: t.TempDir()})
			if tc.wantEvent != "" {
				require.NoError(t, err)
				terminal := 0
				for _, e := range events {
					if e.Terminal() {
						terminal++
					}
				}
				require.Equal(t, 1, terminal, "a retried error must not end the turn early")
				require.Equal(t, agentapi.EventError, events[len(events)-1].Kind)
				require.Equal(t, tc.wantEvent, events[len(events)-1].Text)
				require.Nil(t, events[len(events)-1].Usage, "only turn.completed reports usage")
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestRunAbortInterruptsCLI(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "codex")
	marker := filepath.Join(dir, "interrupted")
	// The reasoning item tells the test the trap is installed.
	script := "#!/bin/sh\ntrap 'touch " + marker + "; exit 1' INT\ncat >/dev/null\n" +
		`echo '{"type":"thread.started","thread_id":"live"}'` + "\n" +
		`echo '{"type":"item.completed","item":{"id":"i","type":"reasoning","text":"working"}}'` + "\n" +
		"while :; do sleep 0.05; done\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newHarness(t, bin)
	state, err := h.Run(ctx, agentserver.Turn{Prompt: "x", Workdir: dir, Config: agentapi.RunConfig{Endpoint: &testEndpoint}}, func(agentapi.Event) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, "live", state, "the thread ID seen so far is kept for the next turn")
	require.FileExists(t, marker, "the CLI gets SIGINT so it can interrupt the turn and save the thread")
}

func TestConfigureWritesCodexHome(t *testing.T) {
	stateDir := t.TempDir()
	skillsA, skillsB := t.TempDir(), t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(skillsA, "review"), 0o755))
	require.NoError(t, os.Mkdir(filepath.Join(skillsB, "review"), 0o755))
	require.NoError(t, os.Mkdir(filepath.Join(skillsB, "deploy"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(skillsB, "notes.txt"), nil, 0o600))

	h := Harness{StateDir: stateDir}
	workdir := "/workspace/repo"
	gateway := agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointOpenAIResponses, BaseURL: "https://gateway.example/openai/v1", AuthHeader: "Authorization", Model: "gpt-5"}
	err := configure(h, workdir, agentapi.RunConfig{
		Endpoint: &gateway,
		MCPServers: map[string]agentapi.MCPServer{
			"multica": {Type: agentapi.MCPRemote, URL: "https://mcp.example/mcp", Headers: map[string]string{"Authorization": "Bearer x", "X-Run": `a"b`}},
			"fs":      {Type: agentapi.MCPLocal, Command: []string{"npx", "-y", `C:\srv`}, Env: map[string]string{"ROOT": "/w"}},
			"bare":    {Type: agentapi.MCPLocal, Command: []string{"srv"}},
		},
		Settings: []byte(`{"ignored":true}`),
	}, skillsA, filepath.Join(stateDir, "missing"), skillsB)
	require.NoError(t, err)

	home := h.codexHome(workdir)
	config, err := os.ReadFile(filepath.Join(home, "config.toml"))
	require.NoError(t, err)
	require.Equal(t, `# Generated by multica-agent-server before each turn; edits are overwritten.
model_provider = "multica"

[features]
unbounded_connection_retries = false
plugins = false
multi_agent = false
memories = false

[agents]
enabled = false

[memories]
generate_memories = false
use_memories = false

[analytics]
enabled = false

[tools.experimental_request_user_input]
enabled = false

[model_providers.multica]
name = "multica"
base_url = "https://gateway.example/openai/v1"
env_key = "CODEX_API_KEY"
wire_api = "responses"
supports_websockets = false
request_max_retries = 3
stream_max_retries = 3
stream_idle_timeout_ms = 300000

[mcp_servers."bare"]
command = "srv"
args = []
default_tools_approval_mode = "approve"

[mcp_servers."fs"]
command = "npx"
args = ["-y", "C:\\srv"]
env = { "ROOT" = "/w" }
default_tools_approval_mode = "approve"

[mcp_servers."multica"]
url = "https://mcp.example/mcp"
http_headers = { "Authorization" = "Bearer x", "X-Run" = "a\"b" }
default_tools_approval_mode = "approve"
`, string(config))

	skills := filepath.Join(home, "skills")
	target, err := os.Readlink(filepath.Join(skills, "review"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(skillsA, "review"), target, "the first skill dir wins")
	target, err = os.Readlink(filepath.Join(skills, "deploy"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(skillsB, "deploy"), target)
	require.NoFileExists(t, filepath.Join(skills, "notes.txt"))

	// Reconfiguring drops stale links but keeps Codex's own entries.
	require.NoError(t, os.Mkdir(filepath.Join(skills, ".system"), 0o755))
	require.NoError(t, configure(h, workdir, agentapi.RunConfig{Endpoint: &testEndpoint}))
	entries, err := os.ReadDir(skills)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, ".system", entries[0].Name())
	config, err = os.ReadFile(filepath.Join(home, "config.toml"))
	require.NoError(t, err)
	require.NotContains(t, string(config), "mcp_servers")
}

func TestConfigureWebTools(t *testing.T) {
	for webTools, want := range map[string]bool{"": false, "builtin": false, agentapi.WebToolsOff: true} {
		h := Harness{StateDir: t.TempDir()}
		require.NoError(t, configure(h, "/w", agentapi.RunConfig{Endpoint: &testEndpoint, WebTools: webTools}))
		config, err := os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
		require.NoError(t, err)
		require.Equal(t, want, strings.Contains(string(config), "\nweb_search = \"disabled\"\n"), webTools)
	}
}

func TestConfigureThinkingLevelAndServiceTier(t *testing.T) {
	h := Harness{StateDir: t.TempDir()}
	require.NoError(t, configure(h, "/w", agentapi.RunConfig{Endpoint: &testEndpoint, ThinkingLevel: "high", ServiceTier: "priority"}))
	config, err := os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
	require.NoError(t, err)
	top, _, _ := strings.Cut(string(config), "\n[")
	require.Contains(t, top, "\nmodel_reasoning_effort = \"high\"\n", "a top-level key, before the first table")
	require.Contains(t, top, "\nservice_tier = \"priority\"\n")

	require.NoError(t, configure(h, "/w", agentapi.RunConfig{Endpoint: &testEndpoint}))
	config, err = os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
	require.NoError(t, err)
	require.NotContains(t, string(config), "model_reasoning_effort")
	require.NotContains(t, string(config), "service_tier")
}

func TestConfigureEndpoint(t *testing.T) {
	endpoint := agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointOpenAIResponses, BaseURL: "https://gw.example/v1", AuthHeader: "authorization", Model: "gpt-5"}
	h := Harness{StateDir: t.TempDir()}
	require.NoError(t, configure(h, "/w", agentapi.RunConfig{Endpoint: &endpoint}))
	config, err := os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
	require.NoError(t, err)
	require.Contains(t, string(config), "\nbase_url = \"https://gw.example/v1\"\nenv_key = \"CODEX_API_KEY\"\nwire_api = \"responses\"\n")
	require.NotContains(t, string(config), "env.example")

	for name, mutate := range map[string]func(*agentapi.Endpoint){
		"chat":      func(e *agentapi.Endpoint) { e.Type = agentapi.EndpointOpenAIChat },
		"anthropic": func(e *agentapi.Endpoint) { e.Type = agentapi.EndpointAnthropic },
		"x-api-key": func(e *agentapi.Endpoint) { e.AuthHeader = "x-api-key" },
	} {
		bad := endpoint
		mutate(&bad)
		require.Error(t, configure(h, "/w", agentapi.RunConfig{Endpoint: &bad}), name)
	}
}

func TestConfigureRejectsBadServers(t *testing.T) {
	tests := map[string]agentapi.MCPServer{
		"no-url": {Type: agentapi.MCPRemote},
	}
	for name, server := range tests {
		t.Run(name, func(t *testing.T) {
			err := configure(Harness{StateDir: t.TempDir()}, "/w", agentapi.RunConfig{Endpoint: &testEndpoint,
				MCPServers: map[string]agentapi.MCPServer{name: server},
			})
			require.Error(t, err)
		})
	}
	err := configure(Harness{StateDir: t.TempDir()}, "/w", agentapi.RunConfig{Endpoint: &testEndpoint,
		MCPServers: map[string]agentapi.MCPServer{"bad name": {Type: agentapi.MCPLocal, Command: []string{"x"}}},
	})
	require.ErrorContains(t, err, "must match")
	require.Error(t, configure(Harness{}, "/w", agentapi.RunConfig{Endpoint: &testEndpoint}), "StateDir is required")
}

func TestTOMLString(t *testing.T) {
	require.Equal(t, `"a\\b\"c\u000A\u0009é"`, tomlString("a\\b\"c\n\té"))
}

func TestUsageExcludesCachedInput(t *testing.T) {
	for usage, want := range map[string]agentapi.Usage{
		`{"input_tokens":100,"cached_input_tokens":60,"cache_write_input_tokens":30,"output_tokens":5}`: {Model: "m", InputTokens: 10, OutputTokens: 5, CacheReadTokens: 60, CacheWriteTokens: 30},
		`{"input_tokens":50,"cached_input_tokens":60}`:                                                  {Model: "m", CacheReadTokens: 60},
	} {
		bin, _ := fakeCodex(t, `{"type":"turn.completed","usage":`+usage+"}\n", 0)
		events, _, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", Config: modelConfig("m"), Workdir: t.TempDir()})
		require.NoError(t, err)
		require.Equal(t, []agentapi.Usage{want}, events[len(events)-1].Usage, usage)
	}
}
