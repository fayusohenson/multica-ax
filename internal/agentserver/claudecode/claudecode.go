// Package claudecode is an agentserver.Harness for the Claude Code CLI. Each
// turn runs `claude -p` with stream-json output; the CLI's own session ID is
// the harness state, so later turns resume the same conversation.
//
// Run configuration is passed explicitly per turn: MCP servers through
// --mcp-config with --strict-mcp-config, so only bridge-approved servers load
// (never a repository's .mcp.json), settings through --settings and the
// thinking level through --effort. Skills are linked into ~/.claude/skills.
package claudecode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver"
	"github.com/fayusohenson/multica-ax/internal/agentserver/cli"
)

// Harness runs Claude Code turns.
type Harness struct {
	// StateDir holds the per-workdir MCP and settings files.
	StateDir string
	// SkillsDir is the user-level skills directory Claude Code scans.
	SkillsDir string
}

func (h Harness) configPaths(workdir string) (mcp, settings string) {
	dir := cli.WorkdirStateDir(h.StateDir, workdir)
	return filepath.Join(dir, "mcp.json"), filepath.Join(dir, "settings.json")
}

// Check implements agentserver.Harness.
func (Harness) Check(cfg agentapi.RunConfig) error {
	_, _, err := render(cfg)
	return err
}

// render renders cfg as the --mcp-config and --settings files.
func render(cfg agentapi.RunConfig) (mcp, settings []byte, err error) {
	servers := map[string]any{}
	for name, server := range cfg.MCPServers {
		entry := map[string]any{}
		switch server.Type {
		case agentapi.MCPRemote:
			entry["type"], entry["url"] = "http", server.URL
			if server.Transport == agentapi.MCPTransportSSE {
				entry["type"] = "sse"
			}
			if len(server.Headers) > 0 {
				entry["headers"] = server.Headers
			}
		case agentapi.MCPLocal:
			entry["type"], entry["command"], entry["args"] = "stdio", server.Command[0], server.Command[1:]
			if len(server.Env) > 0 {
				entry["env"] = server.Env
			}
		}
		servers[name] = entry
	}
	// WebFetch's domain preflight calls api.anthropic.com, which egress may
	// deny; the egress gateway is the allowlist. Settings override this key.
	defaults := map[string]json.RawMessage{"skipWebFetchPreflight": json.RawMessage(`true`)}
	if len(strings.TrimSpace(string(cfg.Settings))) > 0 {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(cfg.Settings, &object); err != nil || object == nil {
			return nil, nil, errors.New("settings must be a JSON object")
		}
		maps.Copy(defaults, object)
	}
	if cfg.WebTools == agentapi.WebToolsOff {
		if err := denyWebTools(defaults); err != nil {
			return nil, nil, err
		}
	}
	if cfg.Endpoint != nil {
		if err := routeEndpoint(defaults, cfg.Endpoint); err != nil {
			return nil, nil, err
		}
	}
	if settings, err = json.Marshal(defaults); err != nil {
		return nil, nil, err
	}
	if mcp, err = json.Marshal(map[string]any{"mcpServers": servers}); err != nil {
		return nil, nil, err
	}
	return mcp, settings, nil
}

func (h Harness) configure(workdir string, cfg agentapi.RunConfig, skillDirs []string) (mcpPath, settingsPath string, err error) {
	if h.StateDir == "" || h.SkillsDir == "" {
		return "", "", errors.New("claudecode: StateDir and SkillsDir are required")
	}
	mcp, settings, err := render(cfg)
	if err != nil {
		return "", "", err
	}
	mcpPath, settingsPath = h.configPaths(workdir)
	if err := os.MkdirAll(filepath.Dir(mcpPath), 0o700); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(mcpPath, mcp, 0o600); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(settingsPath, settings, 0o600); err != nil {
		return "", "", err
	}
	return mcpPath, settingsPath, cli.LinkSkills(h.SkillsDir, skillDirs)
}

const anthropicBaseURL = "https://api.anthropic.com"

// aliasModelEnv name the models Claude Code resolves aliases and background tasks to.
var aliasModelEnv = []string{
	"ANTHROPIC_DEFAULT_HAIKU_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL",
	"ANTHROPIC_DEFAULT_FABLE_MODEL", "ANTHROPIC_SMALL_FAST_MODEL",
}

// routeEndpoint runs after settings are merged so agent_config cannot reroute
// the model. Claude Code treats an empty ANTHROPIC_API_KEY as unset, so bearer
// mode blanks the placeholder to send no x-api-key.
func routeEndpoint(settings map[string]json.RawMessage, e *agentapi.Endpoint) error {
	if caps, _ := agentapi.HarnessCapabilities(agentapi.HarnessClaudeCode); !caps.Accepts(e.Type, e.AuthHeader) {
		return fmt.Errorf("claudecode: endpoint %q is %s with auth_header %s; Claude Code needs %s", e.Name, e.Type, e.AuthHeader, caps.Requirement())
	}
	env := map[string]json.RawMessage{}
	if raw, ok := settings["env"]; ok {
		if err := json.Unmarshal(raw, &env); err != nil || env == nil {
			return errors.New("settings.env must be a JSON object")
		}
	}
	env["ANTHROPIC_BASE_URL"], _ = json.Marshal(e.BaseURL)
	if strings.EqualFold(e.AuthHeader, "Authorization") {
		env["ANTHROPIC_AUTH_TOKEN"], _ = json.Marshal(agentapi.CredentialPlaceholder)
		env["ANTHROPIC_API_KEY"] = json.RawMessage(`""`)
	} else {
		env["ANTHROPIC_API_KEY"], _ = json.Marshal(agentapi.CredentialPlaceholder)
		delete(env, "ANTHROPIC_AUTH_TOKEN")
	}
	// Other endpoints may not serve Claude's alias models, so background tasks
	// use the run's model unless agent_config names one.
	if strings.TrimRight(e.BaseURL, "/") != anthropicBaseURL {
		model, _ := json.Marshal(e.Model)
		for _, name := range aliasModelEnv {
			if _, ok := env[name]; !ok {
				env[name] = model
			}
		}
	}
	var err error
	settings["env"], err = json.Marshal(env)
	return err
}

// denyWebTools appends WebFetch and WebSearch to permissions.deny, after
// settings are merged, so agent_config cannot re-enable them.
func denyWebTools(settings map[string]json.RawMessage) error {
	permissions := map[string]json.RawMessage{}
	if raw, ok := settings["permissions"]; ok {
		if err := json.Unmarshal(raw, &permissions); err != nil || permissions == nil {
			return errors.New("settings.permissions must be a JSON object")
		}
	}
	var deny []string
	if raw, ok := permissions["deny"]; ok {
		if err := json.Unmarshal(raw, &deny); err != nil {
			return errors.New("settings.permissions.deny must be a list of strings")
		}
	}
	encoded, err := json.Marshal(append(deny, "WebFetch", "WebSearch"))
	if err != nil {
		return err
	}
	permissions["deny"] = encoded
	settings["permissions"], err = json.Marshal(permissions)
	return err
}

// Run implements agentserver.Harness.
func (h Harness) Run(ctx context.Context, t agentserver.Turn, emit func(agentapi.Event)) (string, error) {
	mcpPath, settingsPath, err := h.configure(t.Workdir, t.Config, t.SkillDirs)
	if err != nil {
		return t.State, err
	}
	args := []string{"-p", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions",
		"--strict-mcp-config", "--mcp-config", mcpPath, "--settings", settingsPath,
		"--disallowedTools", "AskUserQuestion"}
	if e := t.Config.Endpoint; e != nil {
		args = append(args, "--model", e.Model)
	}
	if t.Config.ThinkingLevel != "" {
		args = append(args, "--effort", t.Config.ThinkingLevel)
	}
	state := t.State
	if state == poisonedState {
		state = ""
	}
	return cli.RunResumable(ctx, state, emit, sessionGone, func(state string, emit func(agentapi.Event)) (string, error) {
		return runCLI(ctx, t, args, state, emit)
	})
}

const poisonedState = "poisoned"

// sessionGone matches what `claude --resume` prints for a session it lacks.
func sessionGone(err error) bool {
	return strings.Contains(err.Error(), "No conversation found")
}

func runCLI(ctx context.Context, t agentserver.Turn, args []string, state string, emit func(agentapi.Event)) (string, error) {
	if state != "" {
		args = append(slices.Clip(args), "--resume", state)
	}
	cmd := exec.CommandContext(ctx, "claude", args...)
	cmd.Dir = t.Workdir
	cmd.Stdin = strings.NewReader(t.Prompt)

	p := parser{state: state, emit: emit}
	if e := t.Config.Endpoint; e != nil {
		p.model = e.Model
	}
	err := cli.Run(ctx, cmd, p.line)
	switch {
	case ctx.Err() != nil:
		return p.state, ctx.Err()
	case p.done:
		// Claude exits non-zero after an error result it already reported.
		if p.poisoned {
			return poisonedState, nil
		}
		return p.state, nil
	case err != nil:
		return p.state, err
	default:
		return p.state, errors.New("claude exited without a result")
	}
}

// parser maps stream-json lines onto agentapi events.
type parser struct {
	state string
	// model is the turn's --model; usage is attributed to it when the result
	// has no modelUsage.
	model string
	emit  func(agentapi.Event)
	// done is set once the result line has produced the terminal event.
	done     bool
	poisoned bool
	refused  bool
}

type streamLine struct {
	Type      string `json:"type"`
	Subtype   string `json:"subtype"`
	SessionID string `json:"session_id"`
	Message   struct {
		Content []contentBlock `json:"content"`
	} `json:"message"`
	IsError bool   `json:"is_error"`
	Result  string `json:"result"`

	TerminalReason  string `json:"terminal_reason"`
	StopReason      string `json:"stop_reason"`
	ParentToolUseID string `json:"parent_tool_use_id"`
	// result only
	Usage *struct {
		InputTokens              int64 `json:"input_tokens"`
		OutputTokens             int64 `json:"output_tokens"`
		CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
	} `json:"usage"`
	ModelUsage map[string]modelUsage `json:"modelUsage"`
}

type modelUsage struct {
	InputTokens              int64 `json:"inputTokens"`
	OutputTokens             int64 `json:"outputTokens"`
	CacheReadInputTokens     int64 `json:"cacheReadInputTokens"`
	CacheCreationInputTokens int64 `json:"cacheCreationInputTokens"`
}

type contentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text"`
	Thinking  string          `json:"thinking"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input"`
	ToolUseID string          `json:"tool_use_id"`
	Content   json.RawMessage `json:"content"`
	IsError   bool            `json:"is_error"`
}

func (p *parser) line(line []byte) {
	var msg streamLine
	if err := json.Unmarshal(line, &msg); err != nil {
		return
	}
	raw := append(json.RawMessage(nil), line...)
	if msg.SessionID != "" {
		p.state = msg.SessionID
	}
	switch msg.Type {
	case "system":
		if msg.Subtype == "model_refusal_no_fallback" && msg.ParentToolUseID == "" {
			p.refused = true
		}
	case "assistant":
		for _, block := range msg.Message.Content {
			switch block.Type {
			case "text":
				if block.Text != "" {
					p.emit(agentapi.Event{Kind: agentapi.EventMessagePart, Text: block.Text, Raw: raw})
				}
			case "thinking":
				if block.Thinking != "" {
					p.emit(agentapi.Event{Kind: agentapi.EventThinking, Text: block.Thinking, Raw: raw})
				}
			case "tool_use":
				p.emit(agentapi.Event{
					Kind:   agentapi.EventToolCall,
					Tool:   block.Name,
					CallID: block.ID,
					Input:  block.Input,
					Text:   agentserver.CompactJSON(block.Input),
					Raw:    raw,
				})
			}
		}
	case "user":
		for _, block := range msg.Message.Content {
			if block.Type == "tool_result" {
				p.emit(agentapi.Event{Kind: agentapi.EventToolResult, CallID: block.ToolUseID, Text: resultText(block.Content), Raw: raw})
			}
		}
	case "result":
		p.done = true
		if reason := p.poisonReason(msg); reason != "" {
			p.poisoned = true
			p.emit(agentapi.Event{Kind: agentapi.EventError, Text: reason, Usage: p.usage(msg), Raw: raw})
			return
		}
		if msg.IsError || msg.Subtype != "success" {
			text := strings.TrimSpace(msg.Result)
			if text == "" {
				text = "claude reported " + msg.Subtype
			}
			p.emit(agentapi.Event{Kind: agentapi.EventError, Text: text, Usage: p.usage(msg), Raw: raw})
			return
		}
		p.emit(agentapi.Event{Kind: agentapi.EventTurnEnd, Text: strings.TrimSpace(msg.Result), Usage: p.usage(msg), Raw: raw})
	}
}

func (p *parser) poisonReason(msg streamLine) string {
	var reason string
	switch {
	case strings.TrimSpace(msg.TerminalReason) == "prompt_too_long":
		reason = "claude ended the turn with terminal_reason=prompt_too_long: the session's context window is exhausted and compaction could not recover it"
	case strings.TrimSpace(msg.StopReason) == "refusal" || (p.refused && msg.IsError):
		reason = "claude ended the turn with stop_reason=refusal: the model declined this conversation, and resuming the session would send the refused message again"
	default:
		return ""
	}
	if detail := strings.TrimSpace(msg.Result); detail != "" {
		reason += " (" + detail + ")"
	}
	return reason
}

// usage reads a result's per-model usage. modelUsage also covers subagent
// and compaction calls, which usage leaves out, so it wins when present.
func (p *parser) usage(msg streamLine) []agentapi.Usage {
	if len(msg.ModelUsage) > 0 {
		out := make([]agentapi.Usage, 0, len(msg.ModelUsage))
		for _, model := range slices.Sorted(maps.Keys(msg.ModelUsage)) {
			u := msg.ModelUsage[model]
			out = append(out, agentapi.Usage{
				Model:            model,
				InputTokens:      u.InputTokens,
				OutputTokens:     u.OutputTokens,
				CacheReadTokens:  u.CacheReadInputTokens,
				CacheWriteTokens: u.CacheCreationInputTokens,
			})
		}
		return out
	}
	if msg.Usage == nil {
		return nil
	}
	return []agentapi.Usage{{
		Model:            p.model,
		InputTokens:      msg.Usage.InputTokens,
		OutputTokens:     msg.Usage.OutputTokens,
		CacheReadTokens:  msg.Usage.CacheReadInputTokens,
		CacheWriteTokens: msg.Usage.CacheCreationInputTokens,
	}}
}

// resultText flattens a tool_result content, which is a string or a list of
// content blocks.
func resultText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var blocks []contentBlock
	if json.Unmarshal(raw, &blocks) != nil {
		return agentserver.CompactJSON(raw)
	}
	var b strings.Builder
	for _, block := range blocks {
		if block.Type == "text" {
			b.WriteString(block.Text)
		}
	}
	return b.String()
}
