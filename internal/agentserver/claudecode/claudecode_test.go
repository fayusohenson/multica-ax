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

func newHarness(t *testing.T, binary string) Harness {
	t.Helper()
	root := t.TempDir()
	return Harness{Binary: binary, StateDir: filepath.Join(root, "state"), SkillsDir: filepath.Join(root, "skills")}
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
	events, state, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "list files", Model: "claude-sonnet-4-5", Workdir: workdir})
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
	require.Equal(t, []string{"-p", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions", "--strict-mcp-config", "--model", "claude-sonnet-4-5"},
		strings.Fields(string(args)), "strict MCP config even before Configure, so a repository's .mcp.json never loads")
	stdin, err := os.ReadFile(stdinFile)
	require.NoError(t, err)
	require.Equal(t, "list files", string(stdin))
}

func TestRunReportsUsage(t *testing.T) {
	const usage = `"usage":{"input_tokens":12,"cache_creation_input_tokens":2048,"cache_read_input_tokens":18432,"output_tokens":512,"server_tool_use":{"web_search_requests":0},"service_tier":"standard"}`
	const modelUsage = `"modelUsage":{` +
		`"claude-sonnet-4-5-20250929":{"inputTokens":12,"outputTokens":512,"cacheReadInputTokens":18432,"cacheCreationInputTokens":2048,"webSearchRequests":0,"costUSD":0.0187449,"contextWindow":200000,"maxOutputTokens":64000},` +
		`"claude-haiku-4-5-20251001":{"inputTokens":3150,"outputTokens":96,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"webSearchRequests":0,"costUSD":0.00363,"contextWindow":200000,"maxOutputTokens":64000}}`
	sonnet := agentapi.Usage{Model: "claude-sonnet-4-5-20250929", InputTokens: 12, OutputTokens: 512, CacheReadTokens: 18432, CacheWriteTokens: 2048, CostUSDTicks: 187_449_000}
	haiku := agentapi.Usage{Model: "claude-haiku-4-5-20251001", InputTokens: 3150, OutputTokens: 96, CostUSDTicks: 36_300_000}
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
			want:   []agentapi.Usage{{Model: "claude-sonnet-4-5", InputTokens: 12, OutputTokens: 512, CacheReadTokens: 18432, CacheWriteTokens: 2048, CostUSDTicks: 187_449_000}},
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
			events, _, err := run(t, newHarness(t, bin), agentserver.Turn{Prompt: "x", Model: tc.model, Workdir: t.TempDir()})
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

// written reads the MCP and settings files Configure wrote for workdir.
func written(t *testing.T, h Harness, workdir string) (mcp, settings string) {
	t.Helper()
	mcpPath, settingsPath, _ := h.configPaths(workdir)
	mcpData, err := os.ReadFile(mcpPath)
	require.NoError(t, err)
	settingsData, err := os.ReadFile(settingsPath)
	require.NoError(t, err)
	return string(mcpData), string(settingsData)
}

func TestConfigureMCPServers(t *testing.T) {
	h := newHarness(t, "")
	workdir := t.TempDir()
	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{
		MCPServers: map[string]agentapi.MCPServer{
			"search": {Type: "remote", URL: "https://mcp.example.com/v1", Headers: map[string]string{"Authorization": "Bearer p"}},
			"fs":     {Type: "local", Command: []string{"npx", "-y", "fs-server"}, Env: map[string]string{"ROOT": "/workspace"}},
		},
	}))
	mcp, _ := written(t, h, workdir)
	require.JSONEq(t, `{"mcpServers":{
		"search":{"type":"http","url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer p"}},
		"fs":{"type":"stdio","command":"npx","args":["-y","fs-server"],"env":{"ROOT":"/workspace"}}
	}}`, mcp)

	// A later run without servers clears them, so --strict-mcp-config loads
	// none.
	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{}))
	mcp, _ = written(t, h, workdir)
	require.JSONEq(t, `{"mcpServers":{}}`, mcp)
}

func TestConfigureErrors(t *testing.T) {
	tests := []struct {
		name string
		h    Harness
		cfg  agentapi.RunConfig
		want string
	}{
		{"unknown server type", newHarness(t, ""), agentapi.RunConfig{MCPServers: map[string]agentapi.MCPServer{"x": {Type: "sse", URL: "https://m.example.com"}}}, `mcp server "x" has unknown type "sse"`},
		{"local without command", newHarness(t, ""), agentapi.RunConfig{MCPServers: map[string]agentapi.MCPServer{"x": {Type: "local"}}}, `mcp server "x" has no command`},
		{"invalid settings", newHarness(t, ""), agentapi.RunConfig{Settings: []byte(`{"model":`)}, "settings must be a JSON object"},
		{"settings not an object", newHarness(t, ""), agentapi.RunConfig{Settings: []byte(`[1]`)}, "settings must be a JSON object"},
		{"permissions not an object", newHarness(t, ""), agentapi.RunConfig{Settings: []byte(`{"permissions":"x"}`), WebTools: agentapi.WebToolsOff}, "settings.permissions must be a JSON object"},
		{"no state dir", Harness{SkillsDir: t.TempDir()}, agentapi.RunConfig{}, "StateDir and SkillsDir are required"},
		{"no skills dir", Harness{StateDir: t.TempDir()}, agentapi.RunConfig{}, "StateDir and SkillsDir are required"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, tc.h.Configure(context.Background(), t.TempDir(), tc.cfg), tc.want)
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
		require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{Settings: []byte(tc.in), WebTools: tc.webTools}))
		_, settings := written(t, h, workdir)
		require.JSONEq(t, tc.want, settings, "settings override the bridge defaults key by key; web_tools off still denies")
	}
}

func TestConfigureLinksSkills(t *testing.T) {
	h := newHarness(t, "")
	perRun, baked := t.TempDir(), t.TempDir()
	for _, dir := range []string{
		filepath.Join(perRun, "review"),
		filepath.Join(baked, "review"),
		filepath.Join(baked, "deploy"),
	} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(baked, "README.md"), nil, 0o600))

	// A stale link from an earlier run and a user-owned skill directory.
	require.NoError(t, os.MkdirAll(h.SkillsDir, 0o755))
	require.NoError(t, os.Symlink(filepath.Join(perRun, "gone"), filepath.Join(h.SkillsDir, "stale")))
	mine := filepath.Join(h.SkillsDir, "deploy")
	require.NoError(t, os.MkdirAll(mine, 0o755))

	missing := filepath.Join(t.TempDir(), "missing")
	require.NoError(t, h.Configure(context.Background(), t.TempDir(), agentapi.RunConfig{SkillDirs: []string{perRun, missing, baked}}))

	entries, err := os.ReadDir(h.SkillsDir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.Equal(t, []string{"deploy", "review"}, names, "the stale link is removed and plain files are not skills")

	target, err := os.Readlink(filepath.Join(h.SkillsDir, "review"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(perRun, "review"), target, "the first directory wins")

	info, err := os.Lstat(mine)
	require.NoError(t, err)
	require.True(t, info.IsDir(), "a user-owned entry is neither replaced nor removed")
}

func TestRunPassesConfigFlags(t *testing.T) {
	bin, argsFile, _ := fakeClaude(t, `{"type":"result","subtype":"success","result":""}`+"\n", 0)
	h := newHarness(t, bin)
	workdir := t.TempDir()

	_, _, err := run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir})
	require.NoError(t, err)
	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.NotContains(t, string(args), "--mcp-config", "nothing to pass before Configure")
	require.NotContains(t, string(args), "--settings")

	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{}))
	_, _, err = run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir})
	require.NoError(t, err)
	args, err = os.ReadFile(argsFile)
	require.NoError(t, err)
	mcpPath, settingsPath, _ := h.configPaths(workdir)
	require.Contains(t, string(args), "--mcp-config\n"+mcpPath+"\n--settings\n"+settingsPath+"\n")
	require.NotContains(t, string(args), "--effort")
}

func TestRunPassesEffort(t *testing.T) {
	bin, argsFile, _ := fakeClaude(t, `{"type":"result","subtype":"success","result":""}`+"\n", 0)
	h := newHarness(t, bin)
	workdir := t.TempDir()

	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{ThinkingLevel: "high", ServiceTier: "priority"}))
	_, _, err := run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir})
	require.NoError(t, err)
	args, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Contains(t, string(args), "--effort\nhigh\n")

	require.NoError(t, h.Configure(context.Background(), workdir, agentapi.RunConfig{}))
	_, _, err = run(t, h, agentserver.Turn{Prompt: "x", Workdir: workdir})
	require.NoError(t, err)
	args, err = os.ReadFile(argsFile)
	require.NoError(t, err)
	require.NotContains(t, string(args), "--effort", "clearing the level drops the flag")
}
