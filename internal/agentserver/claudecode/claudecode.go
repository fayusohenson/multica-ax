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
	"crypto/sha256"
	"encoding/hex"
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
	// Binary is the claude executable; empty means "claude" on PATH.
	Binary string
	// StateDir holds the per-workdir MCP and settings files.
	StateDir string
	// SkillsDir is the user-level skills directory Claude Code scans.
	SkillsDir string
}

func (h Harness) configPaths(workdir string) (mcp, settings, effort string) {
	sum := sha256.Sum256([]byte(workdir))
	dir := filepath.Join(h.StateDir, hex.EncodeToString(sum[:8]))
	return filepath.Join(dir, "mcp.json"), filepath.Join(dir, "settings.json"), filepath.Join(dir, "effort")
}

// Configure implements agentserver.Harness.
func (h Harness) Configure(_ context.Context, workdir string, cfg agentapi.RunConfig) error {
	if h.StateDir == "" || h.SkillsDir == "" {
		return errors.New("claudecode: StateDir and SkillsDir are required")
	}
	servers := map[string]any{}
	for name, server := range cfg.MCPServers {
		entry := map[string]any{}
		switch server.Type {
		case "remote":
			entry["type"], entry["url"] = "http", server.URL
			if len(server.Headers) > 0 {
				entry["headers"] = server.Headers
			}
		case "local":
			if len(server.Command) == 0 {
				return fmt.Errorf("mcp server %q has no command", name)
			}
			entry["type"], entry["command"], entry["args"] = "stdio", server.Command[0], server.Command[1:]
			if len(server.Env) > 0 {
				entry["env"] = server.Env
			}
		default:
			return fmt.Errorf("mcp server %q has unknown type %q", name, server.Type)
		}
		servers[name] = entry
	}
	// WebFetch's domain preflight calls api.anthropic.com, which egress may
	// deny; the egress gateway is the allowlist. Settings override this key.
	defaults := map[string]json.RawMessage{"skipWebFetchPreflight": json.RawMessage(`true`)}
	if len(strings.TrimSpace(string(cfg.Settings))) > 0 {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(cfg.Settings, &object); err != nil || object == nil {
			return errors.New("settings must be a JSON object")
		}
		maps.Copy(defaults, object)
	}
	if cfg.WebTools == agentapi.WebToolsOff {
		if err := denyWebTools(defaults); err != nil {
			return err
		}
	}
	settings, err := json.Marshal(defaults)
	if err != nil {
		return err
	}

	mcpPath, settingsPath, effortPath := h.configPaths(workdir)
	if err := os.MkdirAll(filepath.Dir(mcpPath), 0o700); err != nil {
		return err
	}
	mcp, err := json.Marshal(map[string]any{"mcpServers": servers})
	if err != nil {
		return err
	}
	if err := os.WriteFile(mcpPath, mcp, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(settingsPath, settings, 0o600); err != nil {
		return err
	}
	if cfg.ThinkingLevel == "" {
		if err := os.Remove(effortPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else if err := os.WriteFile(effortPath, []byte(cfg.ThinkingLevel), 0o600); err != nil {
		return err
	}
	return cli.LinkSkills(h.SkillsDir, cfg.SkillDirs)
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
	return cli.RunResumable(ctx, t.State, emit, sessionGone, func(state string, emit func(agentapi.Event)) (string, error) {
		return h.run(ctx, t, state, emit)
	})
}

// sessionGone matches what `claude --resume` prints for a session it lacks.
func sessionGone(err error) bool {
	return strings.Contains(err.Error(), "No conversation found")
}

func (h Harness) run(ctx context.Context, t agentserver.Turn, state string, emit func(agentapi.Event)) (string, error) {
	args := []string{"-p", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions", "--strict-mcp-config"}
	if t.Model != "" {
		args = append(args, "--model", t.Model)
	}
	if state != "" {
		args = append(args, "--resume", state)
	}
	mcpPath, settingsPath, effortPath := h.configPaths(t.Workdir)
	if _, err := os.Stat(mcpPath); err == nil {
		args = append(args, "--mcp-config", mcpPath)
	}
	if _, err := os.Stat(settingsPath); err == nil {
		args = append(args, "--settings", settingsPath)
	}
	if effort, err := os.ReadFile(effortPath); err == nil {
		args = append(args, "--effort", string(effort))
	}

	binary := h.Binary
	if binary == "" {
		binary = "claude"
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = t.Workdir
	cmd.Stdin = strings.NewReader(t.Prompt)

	p := parser{state: state, model: t.Model, emit: emit}
	err := cli.Run(ctx, cmd, p.line)
	switch {
	case ctx.Err() != nil:
		return p.state, ctx.Err()
	case p.done:
		// Claude exits non-zero after an error result it already reported.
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
	done bool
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
	// result only
	Usage *struct {
		InputTokens              int64 `json:"input_tokens"`
		OutputTokens             int64 `json:"output_tokens"`
		CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
	} `json:"usage"`
	TotalCostUSD float64               `json:"total_cost_usd"`
	ModelUsage   map[string]modelUsage `json:"modelUsage"`
}

type modelUsage struct {
	InputTokens              int64   `json:"inputTokens"`
	OutputTokens             int64   `json:"outputTokens"`
	CacheReadInputTokens     int64   `json:"cacheReadInputTokens"`
	CacheCreationInputTokens int64   `json:"cacheCreationInputTokens"`
	CostUSD                  float64 `json:"costUSD"`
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
					Text:   cli.CompactJSON(block.Input),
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
				CostUSDTicks:     agentapi.USDTicks(u.CostUSD),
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
		CostUSDTicks:     agentapi.USDTicks(msg.TotalCostUSD),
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
		return cli.CompactJSON(raw)
	}
	var b strings.Builder
	for _, block := range blocks {
		if block.Type == "text" {
			b.WriteString(block.Text)
		}
	}
	return b.String()
}
