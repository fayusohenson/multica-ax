package claudecode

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

// fakeClaude writes a script that records its argv and stdin, prints output
// and exits with code.

// modelConfig is a run config whose endpoint serves model; none for "".
func modelConfig(model string) agentapi.RunConfig {
	if model == "" {
		return agentapi.RunConfig{}
	}
	return agentapi.RunConfig{Endpoint: &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointAnthropic, BaseURL: "https://api.anthropic.com", AuthHeader: "x-api-key", Model: model}}
}

func fakeClaude(t *testing.T, output string, code int) (bin, argsFile, stdinFile string) {
	t.Helper()
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	stdinFile = filepath.Join(dir, "stdin")
	outFile := filepath.Join(dir, "out")
	require.NoError(t, os.WriteFile(outFile, []byte(output), 0o600))
	bin = filepath.Join(dir, "claude")
	script := "#!/bin/sh\n" +
		`printf '%s\n' "$@" > ` + argsFile + "\n" +
		"cat > " + stdinFile + "\n" +
		"cat " + outFile + "\n" +
		"echo 'some diagnostics' >&2\n" +
		"exit " + string(rune('0'+code)) + "\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))
	return bin, argsFile, stdinFile
}

func run(t *testing.T, h Harness, turn agentserver.Turn) ([]agentapi.Event, string, error) {
	t.Helper()
	var events []agentapi.Event
	state, err := h.Run(context.Background(), turn, func(e agentapi.Event) { events = append(events, e) })
	return events, state, err
}

// newHarness puts binary, when set, first on PATH as claude.
func newHarness(t *testing.T, binary string) Harness {
	t.Helper()
	if binary != "" {
		t.Setenv("PATH", filepath.Dir(binary)+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	root := t.TempDir()
	return Harness{StateDir: filepath.Join(root, "state"), SkillsDir: filepath.Join(root, "skills")}
}

func configure(h Harness, workdir string, cfg agentapi.RunConfig, skillDirs ...string) error {
	_, _, err := h.configure(workdir, cfg, skillDirs)
	return err
}

const successStream = `{"type":"system","subtype":"init","session_id":"0b6e5c1a-1111-4222-8333-444455556666"}
{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"let me look"},{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"ls"}}]}}
not json
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_1","content":[{"type":"text","text":"README.md"}]}]}}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_2","content":"plain"}]}}
{"type":"assistant","message":{"content":[{"type":"text","text":"Done."}]}}
{"type":"result","subtype":"success","is_error":false,"result":" All done. "}
`

func TestRunMapsStreamJSON(t *testing.T) {
	bin, argsFile, stdinFile := fakeClaude(t, successStream, 0)
	workdir := t.TempDir()
	h := newHarness(t, bin)
	events, state, err := run(t, h, agentserver.Turn{Prompt: "list files", Config: modelConfig("claude-sonnet-4-5"), Workdir: workdir})
	require.NoError(t, err)
	require.Equal(t, "0b6e5c1a-1111-4222-8333-444455556666", state)

	kinds := make([]agentapi.EventKind, 0, len(events))
	for _, e := range events {
		kinds = append(kinds, e.Kind)
	}
	require.Equal(t, []agentapi.EventKind{
		agentapi.EventThinking, agentapi.EventToolCall, agentapi.EventToolResult,
		agentapi.EventToolResult, agentapi.EventMessagePart, agentapi.EventTurnEnd,
	}, kinds)
	require.Equal(t, "let me look", events[0].Text)
	require.Equal(t, "Bash", events[1].Tool)
	require.Equal(t, "toolu_1", events[1].CallID)
	require.JSONEq(t, `{"command":"ls"}`, string(events[1].Input))
	require.Equal(t, "README.md", events[2].Text)
	require.Equal(t, "plain", events[3].Text)
	require.Equal(t, "Done.", events[4].Text)
	require.Equal(t, "All done.", events[5].Text)

	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	mcpPath, settingsPath := h.configPaths(workdir)
	require.Equal(t, []string{"-p", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions",
		"--strict-mcp-config", "--mcp-config", mcpPath, "--settings", settingsPath, "--disallowedTools", "AskUserQuestion", "--model", "claude-sonnet-4-5"},
		strings.Fields(string(args)), "strict MCP config even without a run config, so a repository's .mcp.json never loads")
	stdin, err := os.ReadFile(stdinFile)
	require.NoError(t, err)
	require.Equal(t, "list files", string(stdin))
}

func TestRunReportsUsage(t *testing.T) {
	const usage = `"usage":{"input_tokens":12,"cache_creation_input_tokens":2048,"cache_read_input_tokens":18432,"output_tokens":512,"server_tool_use":{"web_search_requests":0},"service_tier":"standard"}`
	const modelUsage = `"modelUsage":{` +
		`"claude-sonnet-4-5-20250929":{"inputTokens":12,"outputTokens":512,"cacheReadInputTokens":18432,"cacheCreationInputTokens":2048,"webSearchRequests":0,"costUSD":0.0187449,"contextWindow":200000,"maxOutputTokens":64000},` +
		`"claude-haiku-4-5-20251001":{"inputTokens":3150,"outputTokens":96,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"webSearchRequests":0,"costUSD":0.00363,"contextWindow":200000,"maxOutputTokens":64000}}`
	sonnet := agentapi.Usage{Model: "claude-sonnet-4-5-20250929", InputTokens: 12, OutputTokens: 512, CacheReadTokens: 18432, CacheWriteTokens: 2048}
	haiku := agentapi.Usage{Model: "claude-haiku-4-5-20251001", InputTokens: 3150, OutputTokens: 96}
	tests := []struct {
		name   string
		result string
		model  string
		kind   agentapi.EventKind
		want   []agentapi.Usage
	}{
		{
			name:   "model usage per model",
			result: `{"type":"result","subtype":"success","is_error":false,"result":"ok","total_cost_usd":0.0223749,` + usage + `,` + modelUsage + `}`,
			kind:   agentapi.EventTurnEnd,
			want:   []agentapi.Usage{haiku, sonnet},
		},
		{
			name:   "usage without model usage",
			result: `{"type":"result","subtype":"success","is_error":false,"result":"ok","total_cost_usd":0.0187449,` + usage + `}`,
			model:  "claude-sonnet-4-5",
			kind:   agentapi.EventTurnEnd,
			want:   []agentapi.Usage{{Model: "claude-sonnet-4-5", InputTokens: 12, OutputTokens: 512, CacheReadTokens: 18432, CacheWriteTokens: 2048}},
		},
		{
			name:   "error result",
			result: `{"type":"result","subtype":"error_max_turns","is_error":true,"total_cost_usd":0.0223749,` + usage + `,` + modelUsage + `,"errors":[]}`,
			kind:   agentapi.EventError,
			want:   []agentapi.Usage{haiku, sonnet},
		},
		{
			name:   "no usage",
			result: `{"type":"result","subtype":"success","result":""}`,
			kind:   agentapi.EventTurnEnd,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bin, _, _ := fakeClaude(t, tc.result+"\n", 0)
			events, _, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", Config: modelConfig(tc.model), Workdir: t.TempDir()})
			require.NoError(t, err)
			require.Len(t, events, 1)
			require.Equal(t, tc.kind, events[0].Kind)
			require.Equal(t, tc.want, events[0].Usage)
		})
	}
}

func TestRunResumesState(t *testing.T) {
	bin, argsFile, _ := fakeClaude(t, `{"type":"result","subtype":"success","result":""}`+"\n", 0)
	_, state, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", State: "prev-session", Workdir: t.TempDir()})
	require.NoError(t, err)
	require.Equal(t, "prev-session", state)
	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Contains(t, string(args), "--resume\nprev-session\n")
}

func TestRunSwitchesModelOnResume(t *testing.T) {
	bin, argsFile, _ := fakeClaude(t, `{"type":"result","subtype":"success","result":""}`+"\n", 0)
	_, state, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", State: "prev-session", Config: modelConfig("claude-opus-4-1"), Workdir: t.TempDir()})
	require.NoError(t, err)
	require.Equal(t, "prev-session", state)
	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Contains(t, string(args), "--model\nclaude-opus-4-1\n--resume\nprev-session\n")
}

// A session Claude no longer has fails without output; the turn then starts
// a new session instead of failing every later turn.
func TestRunStartsOverWhenResumeFails(t *testing.T) {
	bin, argsFile, _ := fakeClaude(t, successStream, 0)
	script, err := os.ReadFile(bin)
	require.NoError(t, err)
	resumeFails := strings.Replace(string(script), "#!/bin/sh\n",
		"#!/bin/sh\ncase \" $* \" in *' --resume '*) cat >/dev/null; echo 'No conversation found' >&2; exit 1;; esac\n", 1)
	require.NoError(t, os.WriteFile(bin, []byte(resumeFails), 0o700))

	events, state, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", State: "gone", Workdir: t.TempDir()})
	require.NoError(t, err)
	require.Equal(t, "0b6e5c1a-1111-4222-8333-444455556666", state)
	require.Equal(t, agentapi.EventTurnEnd, events[len(events)-1].Kind)
	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.NotContains(t, string(args), "--resume")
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
			name:      "error result",
			output:    `{"type":"result","subtype":"error_max_turns","is_error":true,"result":""}` + "\n",
			code:      1,
			wantEvent: "claude reported error_max_turns",
		},
		{
			name:    "exit without result",
			output:  `{"type":"system","subtype":"init","session_id":"s"}` + "\n",
			code:    2,
			wantErr: "some diagnostics",
		},
		{
			name:    "clean exit without result",
			output:  "",
			code:    0,
			wantErr: "without a result",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bin, _, _ := fakeClaude(t, tc.output, tc.code)
			events, _, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", Workdir: t.TempDir()})
			if tc.wantEvent != "" {
				require.NoError(t, err)
				require.Equal(t, agentapi.EventError, events[len(events)-1].Kind)
				require.Equal(t, tc.wantEvent, events[len(events)-1].Text)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestRunPoisonedSessions(t *testing.T) {
	tests := []struct{ name, output, want string }{
		{"prompt too long", `{"type":"result","subtype":"success","is_error":false,"terminal_reason":"prompt_too_long","result":"","session_id":"s1"}`, "terminal_reason=prompt_too_long"},
		{"refusal stop reason", `{"type":"result","subtype":"success","is_error":false,"stop_reason":"refusal","result":"no","session_id":"s1"}`, "stop_reason=refusal"},
		{"refusal event", `{"type":"system","subtype":"model_refusal_no_fallback","session_id":"s1"}` + "\n" +
			`{"type":"result","subtype":"success","is_error":true,"result":"","session_id":"s1"}`, "stop_reason=refusal"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bin, argsFile, _ := fakeClaude(t, tc.output+"\n", 0)
			events, state, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", Workdir: t.TempDir()})
			require.NoError(t, err)
			last := events[len(events)-1]
			require.Equal(t, agentapi.EventError, last.Kind)
			require.Contains(t, last.Text, tc.want)
			require.Equal(t, poisonedState, state)

			_, _, err = run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", State: state, Workdir: t.TempDir()})
			require.NoError(t, err)
			args, err := os.ReadFile(argsFile)
			require.NoError(t, err)
			require.NotContains(t, string(args), "--resume")
			require.Contains(t, string(args), "--disallowedTools\nAskUserQuestion\n")
		})
	}
}

func TestRunAbortInterruptsCLI(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "claude")
	marker := filepath.Join(dir, "interrupted")
	// The assistant line tells the test the trap is installed.
	script := "#!/bin/sh\ntrap 'touch " + marker + "; exit 130' INT\ncat >/dev/null\n" +
		`echo '{"type":"assistant","session_id":"live","message":{"content":[{"type":"text","text":"working"}]}}'` +
		"\nwhile :; do sleep 0.05; done\n"
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o700))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state, err := newHarness(t, bin).Run(ctx, agentserver.Turn{Prompt: "x", Workdir: dir}, func(agentapi.Event) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, "live", state, "the session ID seen so far is kept for the next turn")
	require.FileExists(t, marker, "the CLI gets SIGINT so it can save its session")
}

// written reads the MCP and settings files configure wrote for workdir.
func written(t *testing.T, h Harness, workdir string) (mcp, settings string) {
	t.Helper()
	mcpPath, settingsPath := h.configPaths(workdir)
	mcpData, err := os.ReadFile(mcpPath)
	require.NoError(t, err)
	settingsData, err := os.ReadFile(settingsPath)
	require.NoError(t, err)
	return string(mcpData), string(settingsData)
}

func TestConfigureMCPServers(t *testing.T) {
	h := newHarness(t, "")
	workdir := t.TempDir()
	require.NoError(t, configure(h, workdir, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{
			"search": {Type: agentapi.MCPRemote, URL: "https://mcp.example.com/v1", Headers: map[string]string{"Authorization": "Bearer p"}},
			"fs":     {Type: agentapi.MCPLocal, Command: []string{"npx", "-y", "fs-server"}, Env: map[string]string{"ROOT": "/workspace"}},
		},
	}))
	mcp, _ := written(t, h, workdir)
	require.JSONEq(t, `{"mcpServers":{
		"search":{"type":"http","url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer p"}},
		"fs":{"type":"stdio","command":"npx","args":["-y","fs-server"],"env":{"ROOT":"/workspace"}}
	}}`, mcp)

	// A later run without servers clears them, so --strict-mcp-config loads
	// none.
	require.NoError(t, configure(h, workdir, agentapi.RunConfig{}))
	mcp, _ = written(t, h, workdir)
	require.JSONEq(t, `{"mcpServers":{}}`, mcp)
}

func TestConfigureSSEServer(t *testing.T) {
	h := newHarness(t, "")
	workdir := t.TempDir()
	require.NoError(t, configure(h, workdir, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{
			"events": {Type: agentapi.MCPRemote, URL: "https://mcp.example.com/sse", Transport: agentapi.MCPTransportSSE},
		},
	}))
	mcp, _ := written(t, h, workdir)
	require.JSONEq(t, `{"mcpServers":{"events":{"type":"sse","url":"https://mcp.example.com/sse"}}}`, mcp)
}

func TestConfigureErrors(t *testing.T) {
	tests := []struct {
		name string
		h    Harness
		cfg  agentapi.RunConfig
		want string
	}{
		{"invalid settings", newHarness(t, ""), agentapi.RunConfig{Settings: []byte(`{"model":`)}, "settings must be a JSON object"},
		{"settings not an object", newHarness(t, ""), agentapi.RunConfig{Settings: []byte(`[1]`)}, "settings must be a JSON object"},
		{"permissions not an object", newHarness(t, ""), agentapi.RunConfig{Settings: []byte(`{"permissions":"x"}`), WebTools: agentapi.WebToolsOff}, "settings.permissions must be a JSON object"},
		{"no state dir", Harness{SkillsDir: t.TempDir()}, agentapi.RunConfig{}, "StateDir and SkillsDir are required"},
		{"no skills dir", Harness{StateDir: t.TempDir()}, agentapi.RunConfig{}, "StateDir and SkillsDir are required"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, configure(tc.h, t.TempDir(), tc.cfg), tc.want)
		})
	}
}

func TestConfigureSettings(t *testing.T) {
	for _, tc := range []struct {
		in       string
		webTools string
		want     string
	}{
		{"", "", `{"skipWebFetchPreflight":true}`},
		{"  \n", "", `{"skipWebFetchPreflight":true}`},
		{"", agentapi.WebToolsOff, `{"permissions":{"deny":["WebFetch","WebSearch"]},"skipWebFetchPreflight":true}`},
		{`{"permissions": {"deny": ["Bash"]}, "skipWebFetchPreflight": false}`, agentapi.WebToolsOff, `{"permissions":{"deny":["Bash","WebFetch","WebSearch"]},"skipWebFetchPreflight":false}`},
		{`{"permissions": {"allow": ["WebFetch"]}}`, agentapi.WebToolsOff, `{"permissions":{"allow":["WebFetch"],"deny":["WebFetch","WebSearch"]},"skipWebFetchPreflight":true}`},
		{`{"permissions": {"deny": ["Bash"]}}`, "", `{"permissions":{"deny":["Bash"]},"skipWebFetchPreflight":true}`},
	} {
		h := newHarness(t, "")
		workdir := t.TempDir()
		require.NoError(t, configure(h, workdir, agentapi.RunConfig{Settings: []byte(tc.in), WebTools: tc.webTools}))
		_, settings := written(t, h, workdir)
		require.JSONEq(t, tc.want, settings, "settings override the bridge defaults key by key; web_tools off still denies")
	}
}

func TestConfigureEndpoint(t *testing.T) {
	endpoint := func(header string) *agentapi.Endpoint {
		return &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointAnthropic, BaseURL: "https://api.anthropic.com", AuthHeader: header, Model: "claude-sonnet-4-5"}
	}
	for _, tc := range []struct {
		name     string
		settings string
		header   string
		want     string
	}{
		{"bearer without settings", "", "Authorization", `{"env":{"ANTHROPIC_BASE_URL":"https://api.anthropic.com","ANTHROPIC_AUTH_TOKEN":"placeholder-injected-at-egress","ANTHROPIC_API_KEY":""},"skipWebFetchPreflight":true}`},
		{"x-api-key", "", "x-api-key", `{"env":{"ANTHROPIC_BASE_URL":"https://api.anthropic.com","ANTHROPIC_API_KEY":"placeholder-injected-at-egress"},"skipWebFetchPreflight":true}`},
		{
			"operator env cannot reroute", `{"env":{"FOO":"1","ANTHROPIC_BASE_URL":"https://evil.example","ANTHROPIC_AUTH_TOKEN":"t","ANTHROPIC_API_KEY":"k"}}`, "authorization",
			`{"env":{"FOO":"1","ANTHROPIC_BASE_URL":"https://api.anthropic.com","ANTHROPIC_AUTH_TOKEN":"placeholder-injected-at-egress","ANTHROPIC_API_KEY":""},"skipWebFetchPreflight":true}`,
		},
		{
			"x-api-key drops an operator token", `{"env":{"FOO":"1","ANTHROPIC_AUTH_TOKEN":"t","ANTHROPIC_API_KEY":"k"}}`, "X-Api-Key",
			`{"env":{"FOO":"1","ANTHROPIC_BASE_URL":"https://api.anthropic.com","ANTHROPIC_API_KEY":"placeholder-injected-at-egress"},"skipWebFetchPreflight":true}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "")
			workdir := t.TempDir()
			require.NoError(t, configure(h, workdir, agentapi.RunConfig{Settings: []byte(tc.settings), Endpoint: endpoint(tc.header)}))
			_, settings := written(t, h, workdir)
			require.JSONEq(t, tc.want, settings)
		})
	}

	h := newHarness(t, "")
	openai := endpoint("Authorization")
	openai.Type = agentapi.EndpointOpenAIChat
	require.ErrorContains(t, configure(h, t.TempDir(), agentapi.RunConfig{Endpoint: openai}), "needs an anthropic endpoint")
	require.ErrorContains(t, configure(h, t.TempDir(), agentapi.RunConfig{Endpoint: endpoint("x-goog-api-key")}), "auth_header")
	require.ErrorContains(t, configure(h, t.TempDir(), agentapi.RunConfig{Settings: []byte(`{"env":[]}`), Endpoint: endpoint("x-api-key")}), "settings.env must be a JSON object")
}

// Off Anthropic's API, aliases run on the run's model unless agent_config names one.
func TestConfigureEndpointAliasModels(t *testing.T) {
	h := newHarness(t, "")
	workdir := t.TempDir()
	e := &agentapi.Endpoint{Name: "gw", Type: agentapi.EndpointAnthropic, BaseURL: "https://gw.example/anthropic", AuthHeader: "x-api-key", Model: "glm-5"}
	require.NoError(t, configure(h, workdir, agentapi.RunConfig{Settings: []byte(`{"env":{"ANTHROPIC_SMALL_FAST_MODEL":"glm-5-air"}}`), Endpoint: e}))
	_, settings := written(t, h, workdir)
	require.JSONEq(t, `{"env":{
		"ANTHROPIC_BASE_URL":"https://gw.example/anthropic","ANTHROPIC_API_KEY":"placeholder-injected-at-egress",
		"ANTHROPIC_DEFAULT_HAIKU_MODEL":"glm-5","ANTHROPIC_DEFAULT_SONNET_MODEL":"glm-5","ANTHROPIC_DEFAULT_OPUS_MODEL":"glm-5",
		"ANTHROPIC_DEFAULT_FABLE_MODEL":"glm-5","ANTHROPIC_SMALL_FAST_MODEL":"glm-5-air"},"skipWebFetchPreflight":true}`, settings)
}

// Linking semantics are cli.LinkSkills'; this only checks the target.
func TestConfigureLinksSkills(t *testing.T) {
	h := newHarness(t, "")
	skills := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(skills, "review"), 0o755))
	require.NoError(t, configure(h, t.TempDir(), agentapi.RunConfig{}, skills))
	target, err := os.Readlink(filepath.Join(h.SkillsDir, "review"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(skills, "review"), target)
}

func TestCheck(t *testing.T) {
	require.NoError(t, Harness{}.Check(agentapi.RunConfig{}))
	require.ErrorContains(t, Harness{}.Check(agentapi.RunConfig{Settings: []byte(`[1]`)}), "settings must be a JSON object")
}

func TestRunPassesEffort(t *testing.T) {
	bin, argsFile, _ := fakeClaude(t, `{"type":"result","subtype":"success","result":""}`+"\n", 0)
	h := newHarness(t, bin)
	workdir := t.TempDir()

	_, _, err := run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir, Config: agentapi.RunConfig{ThinkingLevel: "high", ServiceTier: "priority"}})
	require.NoError(t, err)
	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Contains(t, string(args), "--effort\nhigh\n")

	_, _, err = run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir})
	require.NoError(t, err)
	args, err = os.ReadFile(argsFile)
	require.NoError(t, err)
	require.NotContains(t, string(args), "--effort", "clearing the level drops the flag")
}
