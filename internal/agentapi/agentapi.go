// Package agentapi is the wire contract between the bridge and an agent
// server running inside a task: HTTP+JSON with an SSE event stream, guarded by
// Basic auth. It mirrors provider.Session so any agent harness can sit behind
// it.
//
//	POST /v1/sessions                      CreateSessionRequest -> 201 Session
//	GET  /v1/sessions/{id}                 -> Session
//	POST /v1/sessions/{id}/prompt          PromptRequest -> 202 PromptResponse (409 while a turn runs, 413 when too large, 503 during shutdown)
//	POST /v1/sessions/{id}/abort           -> 204; the turn then ends with a cancelled error event
//	POST /v1/sessions/{id}/wait            -> 204 once idle (long poll; 408 when it times out first)
//	GET  /v1/sessions/{id}/messages        -> []Message
//	GET  /v1/sessions/{id}/events?after=N  -> text/event-stream of Event (416 when N is past the end: reset the cursor)
//	GET  /v1/sessions/{id}/events/latest   -> LatestEventResponse
//	PUT  /v1/sessions/{id}/config          RunConfig -> 204
//	GET  /v1/sessions/{id}/files/{path}    -> file bytes (404 when absent)
//	PUT  /v1/sessions/{id}/files/{path}    file bytes -> 204
//	GET  /healthz                          -> 204
//
// RunConfig is applied before each turn: the harness writes it into its own
// native configuration under the state directory (OpenCode's OPENCODE_CONFIG
// file, the mcp.json and settings.json Claude Code gets through --mcp-config
// and --settings, Codex's $CODEX_HOME/config.toml).
//
// Event IDs are decimal sequence numbers, strictly increasing per session and
// durable across server restarts, so a client resumes with after=<last ID>.
// An event is published only once persisted; one that cannot be fails its turn.
// Only the password of the Basic credentials is checked.
package agentapi

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"time"
)

// PasswordEnv names the environment variable holding the Basic-auth password.
const PasswordEnv = "MULTICA_AGENT_SERVER_PASSWORD"

// CreateSessionRequest starts a session.
type CreateSessionRequest struct {
	Model   string `json:"model,omitempty"`
	Agent   string `json:"agent,omitempty"`
	Workdir string `json:"workdir"`
}

// RunConfig is the per-run agent configuration.
type RunConfig struct {
	// MCPServers are keyed by server name.
	MCPServers map[string]MCPServer `json:"mcp_servers,omitempty"`
	// SkillDirs lists directories of skills (one subdirectory with a SKILL.md
	// per skill), highest precedence first.
	SkillDirs []string `json:"skill_dirs,omitempty"`
	// Settings is a harness-native config fragment merged over the harness's
	// defaults; its format depends on the harness.
	Settings json.RawMessage `json:"settings,omitempty"`
	// WebTools is WebToolsOff to turn off the harness's built-in URL-fetch
	// and web-search tools; empty keeps them. Settings may still override.
	WebTools string `json:"web_tools,omitempty"`
	// ThinkingLevel is the agent's reasoning effort in the harness's vocabulary; empty keeps the harness default.
	ThinkingLevel string `json:"thinking_level,omitempty"`
	// ServiceTier is the agent's service tier (Codex only); empty keeps the default.
	ServiceTier string `json:"service_tier,omitempty"`
}

// configWord is what ThinkingLevel and ServiceTier may hold: they reach a
// command line and a TOML file.
var configWord = regexp.MustCompile(`^[A-Za-z0-9_.-]{0,64}$`)

// IsConfigWord reports whether s may be a ThinkingLevel or ServiceTier.
func IsConfigWord(s string) bool { return configWord.MatchString(s) }

// Validate rejects a ThinkingLevel or ServiceTier outside configWord.
func (c RunConfig) Validate() error {
	if !configWord.MatchString(c.ThinkingLevel) {
		return fmt.Errorf("thinking_level %q must match %s", c.ThinkingLevel, configWord)
	}
	if !configWord.MatchString(c.ServiceTier) {
		return fmt.Errorf("service_tier %q must match %s", c.ServiceTier, configWord)
	}
	return nil
}

// WebToolsOff is the RunConfig.WebTools value that turns built-in web tools off.
const WebToolsOff = "off"

// MCPServer is one MCP server.
type MCPServer struct {
	// Type is "remote" (URL, Headers) or "local" (Command, Env).
	Type    string            `json:"type"`
	URL     string            `json:"url,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Command []string          `json:"command,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

// Session describes one session.
type Session struct {
	ID      string `json:"id"`
	Workdir string `json:"workdir"`
	Model   string `json:"model,omitempty"`
	Agent   string `json:"agent,omitempty"`
	Busy    bool   `json:"busy"`
}

// PromptRequest starts a turn.
type PromptRequest struct {
	Text string `json:"text"`
}

// PromptResponse identifies the user message a prompt created.
type PromptResponse struct {
	MessageID string `json:"message_id"`
}

// LatestEventResponse reports the current end of the event log; ID is empty
// for a session without events.
type LatestEventResponse struct {
	ID string `json:"id"`
}

// Message is one user or assistant message.
type Message struct {
	ID   string    `json:"id"`
	Role string    `json:"role"`
	Text string    `json:"text"`
	Time time.Time `json:"time"`
}

// EventKind classifies an event. The values match provider.EventKind.
type EventKind string

// Event kinds.
const (
	EventToolCall    EventKind = "tool_call"
	EventToolResult  EventKind = "tool_result"
	EventMessagePart EventKind = "message_part"
	EventThinking    EventKind = "thinking"
	EventTurnEnd     EventKind = "turn_end"
	EventError       EventKind = "error"
	EventPermission  EventKind = "permission"
)

// Event is one normalized session event. Every turn ends with exactly one
// turn_end or error event; a turn_end's Text is the turn's final answer.
type Event struct {
	ID        string          `json:"id"`
	Kind      EventKind       `json:"kind"`
	Time      time.Time       `json:"time"`
	Text      string          `json:"text,omitempty"`
	Tool      string          `json:"tool,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Files     []File          `json:"files,omitempty"`
	Cancelled bool            `json:"cancelled,omitempty"`
	// Usage is set on terminal events: on turn_end, and on error when the
	// harness reports usage for the failed turn. One entry per model.
	Usage []Usage         `json:"usage,omitempty"`
	Raw   json.RawMessage `json:"raw,omitempty"`
}

// Usage is the token usage of one model during a turn.
type Usage struct {
	Model            string `json:"model,omitempty"`
	InputTokens      int64  `json:"input_tokens,omitempty"`
	OutputTokens     int64  `json:"output_tokens,omitempty"`
	CacheReadTokens  int64  `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int64  `json:"cache_write_tokens,omitempty"`
	// CostUSDTicks is the harness's own price in 1e-10 USD; 0 means unknown.
	CostUSDTicks int64 `json:"cost_usd_ticks,omitempty"`
}

// USDTicks converts a price in dollars to CostUSDTicks, rounding to the
// nearest tick.
func USDTicks(usd float64) int64 {
	if !(usd > 0) || math.IsInf(usd, 0) {
		return 0
	}
	return int64(math.Round(usd * 1e10))
}

// File is a file a tool produced.
type File struct {
	URI  string `json:"uri"`
	MIME string `json:"mime,omitempty"`
	Name string `json:"name,omitempty"`
}

// Terminal reports whether e ends a turn.
func (e Event) Terminal() bool {
	return e.Kind == EventTurnEnd || e.Kind == EventError
}
