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

func run(t *testing.T, h Harness, turn agentserver.Turn) ([]agentapi.Event, string, error) {
	t.Helper()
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
	t.Setenv("OPENAI_BASE_URL", "")
	t.Setenv("OPENAI_API_KEY", "placeholder")
	t.Setenv("CODEX_API_KEY", "")
	bin, dir := fakeCodex(t, successStream, 0)
	workdir := t.TempDir()
	h := Harness{Binary: bin, StateDir: t.TempDir()}
	events, state, err := run(t, h, agentserver.Turn{Prompt: "list files", Model: "gpt-5.5-codex", Workdir: workdir})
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
	require.Equal(t, []string{h.codexHome(workdir), "placeholder"}, readLines(t, filepath.Join(dir, "env")))
	require.DirExists(t, h.codexHome(workdir))
}

func TestRunResumesThread(t *testing.T) {
	t.Setenv("OPENAI_BASE_URL", "https://gateway.example/v1")
	t.Setenv("CODEX_API_KEY", "codex-key")
	bin, dir := fakeCodex(t, `{"type":"turn.completed","usage":{}}`+"\n", 0)
	workdir := t.TempDir()
	h := Harness{Binary: bin, StateDir: t.TempDir()}
	_, state, err := run(t, h, agentserver.Turn{Prompt: "x", State: "prev-thread", Workdir: workdir})
	require.NoError(t, err)
	require.Equal(t, "prev-thread", state)
	require.Equal(t, []string{
		"exec", "--json", "--color", "never", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox",
		"-C", workdir, "resume", "prev-thread", "-",
	}, readLines(t, filepath.Join(dir, "args")))
	require.Equal(t, "codex-key", readLines(t, filepath.Join(dir, "env"))[1])

	// Without a prior Configure, Run writes the provider config itself.
	config, err := os.ReadFile(filepath.Join(h.codexHome(workdir), "config.toml"))
	require.NoError(t, err)
	require.Contains(t, string(config), `base_url = "https://gateway.example/v1"`)
	require.NotContains(t, string(config), "mcp_servers")
}

// A thread Codex no longer has fails without output; the turn then starts a
// new thread instead of failing every later turn.
func TestRunStartsOverWhenResumeFails(t *testing.T) {
	t.Setenv("OPENAI_BASE_URL", "")
	bin, dir := fakeCodex(t, successStream, 0)
	script, err := os.ReadFile(bin)
	require.NoError(t, err)
	resumeFails := strings.Replace(string(script), "#!/bin/sh\n",
		"#!/bin/sh\ncase \" $* \" in *' resume '*) cat >/dev/null; echo 'Error: thread/resume: no rollout found' >&2; exit 1;; esac\n", 1)
	require.NoError(t, os.WriteFile(bin, []byte(resumeFails), 0o700))

	events, state, err := run(t, Harness{Binary: bin, StateDir: t.TempDir()}, agentserver.Turn{Prompt: "x", State: "gone", Workdir: t.TempDir()})
	require.NoError(t, err)
	require.Equal(t, "0199a213-81c0-7800-8aa1-bbab2a035a53", state)
	require.Equal(t, agentapi.EventTurnEnd, events[len(events)-1].Kind)
	require.NotContains(t, readLines(t, filepath.Join(dir, "args")), "resume")
}

func TestRunKeepsConfiguredServers(t *testing.T) {
	t.Setenv("OPENAI_BASE_URL", "")
	bin, _ := fakeCodex(t, `{"type":"turn.completed","usage":{}}`+"\n", 0)
	workdir := t.TempDir()
	h := Harness{Binary: bin, StateDir: t.TempDir()}
	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{"multica": {Type: "remote", URL: "https://mcp.example/mcp"}},
	}))
	_, _, err := run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir})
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
			events, _, err := run(t, Harness{Binary: bin, StateDir: t.TempDir()}, agentserver.Turn{Prompt: "x", Workdir: t.TempDir()})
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
	state, err := Harness{Binary: bin, StateDir: t.TempDir()}.Run(ctx, agentserver.Turn{Prompt: "x", Workdir: dir}, func(agentapi.Event) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, "live", state, "the thread ID seen so far is kept for the next turn")
	require.FileExists(t, marker, "the CLI gets SIGINT so it can interrupt the turn and save the thread")
}

func TestConfigureWritesCodexHome(t *testing.T) {
	t.Setenv("OPENAI_BASE_URL", "https://gateway.example/openai/v1")
	stateDir := t.TempDir()
	skillsA, skillsB := t.TempDir(), t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(skillsA, "review"), 0o755))
	require.NoError(t, os.Mkdir(filepath.Join(skillsB, "review"), 0o755))
	require.NoError(t, os.Mkdir(filepath.Join(skillsB, "deploy"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(skillsB, "notes.txt"), nil, 0o600))

	h := Harness{StateDir: stateDir}
	workdir := "/workspace/repo"
	err := h.Configure(context.Background(), workdir, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{
			"multica": {Type: "remote", URL: "https://mcp.example/mcp", Headers: map[string]string{"Authorization": "Bearer x", "X-Run": `a"b`}},
			"fs":      {Type: "local", Command: []string{"npx", "-y", `C:\srv`}, Env: map[string]string{"ROOT": "/w"}},
			"bare":    {Type: "local", Command: []string{"srv"}},
		},
		SkillDirs: []string{skillsA, filepath.Join(stateDir, "missing"), skillsB},
		Settings:  []byte(`{"ignored":true}`),
	})
	require.NoError(t, err)

	home := h.codexHome(workdir)
	config, err := os.ReadFile(filepath.Join(home, "config.toml"))
	require.NoError(t, err)
	require.Equal(t, `# Generated by multica-agent-server before each turn; edits are overwritten.
model_provider = "multica"

[features]
unbounded_connection_retries = false
plugins = false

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
	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{}))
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
		require.NoError(t, h.Configure(context.Background(), "/w", agentapi.RunConfig{WebTools: webTools}))
		config, err := os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
		require.NoError(t, err)
		require.Equal(t, want, strings.Contains(string(config), "\nweb_search = \"disabled\"\n"), webTools)
	}
}

func TestConfigureThinkingLevelAndServiceTier(t *testing.T) {
	h := Harness{StateDir: t.TempDir()}
	require.NoError(t, h.Configure(context.Background(), "/w", agentapi.RunConfig{ThinkingLevel: "high", ServiceTier: "priority"}))
	config, err := os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
	require.NoError(t, err)
	top, _, _ := strings.Cut(string(config), "\n[")
	require.Contains(t, top, "\nmodel_reasoning_effort = \"high\"\n", "a top-level key, before the first table")
	require.Contains(t, top, "\nservice_tier = \"priority\"\n")

	require.NoError(t, h.Configure(context.Background(), "/w", agentapi.RunConfig{}))
	config, err = os.ReadFile(filepath.Join(h.codexHome("/w"), configFile))
	require.NoError(t, err)
	require.NotContains(t, string(config), "model_reasoning_effort")
	require.NotContains(t, string(config), "service_tier")
}

func TestConfigureRejectsBadServers(t *testing.T) {
	tests := map[string]agentapi.MCPServer{
		"no-command": {Type: "local"},
		"no-url":     {Type: "remote"},
		"unknown":    {Type: "sse"},
	}
	for name, server := range tests {
		t.Run(name, func(t *testing.T) {
			err := Harness{StateDir: t.TempDir()}.Configure(context.Background(), "/w", agentapi.RunConfig{
				MCPServers: map[string]agentapi.MCPServer{name: server},
			})
			require.Error(t, err)
		})
	}
	err := Harness{StateDir: t.TempDir()}.Configure(context.Background(), "/w", agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{"bad name": {Type: "local", Command: []string{"x"}}},
	})
	require.ErrorContains(t, err, "must match")
	require.Error(t, Harness{}.Configure(context.Background(), "/w", agentapi.RunConfig{}))
}

func TestTOMLString(t *testing.T) {
	require.Equal(t, `"a\\b\"c\u000A\u0009é"`, tomlString("a\\b\"c\n\té"))
}

func TestUsageExcludesCachedInput(t *testing.T) {
	p := &parser{model: "m"}
	require.Equal(t, []agentapi.Usage{{Model: "m", InputTokens: 10, OutputTokens: 5, CacheReadTokens: 60, CacheWriteTokens: 30}},
		p.usage(&usage{InputTokens: 100, CachedInputTokens: 60, CacheWriteInputTokens: 30, OutputTokens: 5}))
	require.Zero(t, p.usage(&usage{InputTokens: 50, CachedInputTokens: 60})[0].InputTokens)
}
