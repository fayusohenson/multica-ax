// Package agentapi is the wire contract between the bridge and an agent
// server running inside a task: HTTP+JSON with an SSE event stream, guarded by
// Basic auth. Any agent harness can sit behind it.
//
//	POST /v1/sessions                      CreateSessionRequest -> 201 Session
//	GET  /v1/sessions/{id}                 -> Session
//	POST /v1/sessions/{id}/prompt          PromptRequest -> 202 (a repeat of the current turn's ID is a no-op; 409 while another turn runs or before the first config, 413 when too large, 503 during shutdown)
//	POST /v1/sessions/{id}/abort           -> 204; the turn then ends with a cancelled error event
//	POST /v1/sessions/{id}/wait            -> 204 once idle (long poll; 408 when it times out first)
//	GET  /v1/sessions/{id}/events?after=N  -> text/event-stream of Event (416 when N is past the end: reset the cursor)
//	GET  /v1/sessions/{id}/events/latest   -> LatestEventResponse
//	PUT  /v1/sessions/{id}/config          RunConfig -> 204
//	PUT  /v1/sessions/{id}/workspace       WorkspaceRequest -> 202; clones or fetches while the session is busy, then sets Session.Workspace (409 during a turn)
//	DELETE /v1/sessions/{id}/skills        -> 204; removes the session's skills (409 while busy)
//	PUT  /v1/sessions/{id}/skills/{name}/{path} file bytes -> 204 (409 while busy)
//	GET  /v1/sessions/{id}/files/{path}    -> file bytes (404 when absent)
//	PUT  /v1/sessions/{id}/files/{path}    file bytes -> 204
//	GET  /healthz                          -> 204
//
// RunConfig is applied before each turn: the harness derives the CLI model
// from its Endpoint and ThinkingLevel and writes the rest, plus the session's
// skills ahead of the image's, into its own native configuration (OpenCode's OPENCODE_CONFIG_CONTENT, the mcp.json and
// settings.json Claude Code gets through --mcp-config and --settings, Codex's
// $CODEX_HOME/config.toml).
//
// Event IDs are decimal sequence numbers, strictly increasing per session and
// durable across server restarts, so a client resumes with after=<last ID>.
// An event is published only once persisted; one that cannot be fails its turn.
// Only the password of the Basic credentials, the task token, is checked.
package agentapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
)

// CreateSessionRequest starts a session.
type CreateSessionRequest struct {
	Agent string `json:"agent,omitempty"`
}

// RunConfig is the per-run agent configuration.
type RunConfig struct {
	MCPServers map[string]MCPServer `json:"mcp_servers,omitempty"`
	// Settings is a harness-native config fragment merged over the harness's
	// defaults; its format depends on the harness.
	Settings json.RawMessage `json:"settings,omitempty"`
	// WebTools is WebToolsOff to turn off the harness's built-in URL-fetch
	// and web-search tools; empty keeps them. Settings may still override.
	WebTools string `json:"web_tools,omitempty"`
	// ThinkingLevel is in the harness's vocabulary; empty keeps its default.
	ThinkingLevel string `json:"thinking_level,omitempty"`
	// ServiceTier is Codex only.
	ServiceTier string `json:"service_tier,omitempty"`
	// Endpoint is the run's model route and model; required.
	Endpoint *Endpoint `json:"endpoint,omitempty"`
}

// Endpoint is the model endpoint a run uses.
type Endpoint struct {
	Name string `json:"name"` // DNS label; the OpenCode provider key and "endpoint/" model prefix
	Type string `json:"type"` // one of the Endpoint* constants
	// BaseURL is the full API base; for anthropic without /v1 (the
	// ANTHROPIC_BASE_URL form).
	BaseURL    string `json:"base_url"`
	AuthHeader string `json:"auth_header"`
	Model      string `json:"model"` // bare model id
}

// Validate rejects fields that could not be routed or would break harness configs.
func (e Endpoint) Validate() error {
	if !dnsLabel.MatchString(e.Name) {
		return fmt.Errorf("endpoint name %q must be a DNS label", e.Name)
	}
	if !slices.Contains(endpointTypes, e.Type) {
		return fmt.Errorf("endpoint %q: type %q must be one of %s", e.Name, e.Type, strings.Join(endpointTypes, ", "))
	}
	u, err := url.Parse(e.BaseURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(e.BaseURL, "#") {
		return fmt.Errorf("endpoint %q: base_url %q must be an https URL without userinfo, query or fragment", e.Name, e.BaseURL)
	}
	if !headerToken.MatchString(e.AuthHeader) {
		return fmt.Errorf("endpoint %q: auth_header %q must be an HTTP field name", e.Name, e.AuthHeader)
	}
	if e.Model == "" || ValidateModel(e.Model) != nil {
		return fmt.Errorf("endpoint %q: model %q must be non-empty without control characters or a leading '-'", e.Name, e.Model)
	}
	return nil
}

// ValidateModel rejects a model unsafe for a command line or config file.
func ValidateModel(model string) error {
	if strings.HasPrefix(model, "-") || strings.ContainsFunc(model, unicode.IsControl) {
		return fmt.Errorf("model %q must not start with '-' or contain control characters", model)
	}
	return nil
}

// configWord is what ThinkingLevel and ServiceTier may hold: they reach a
// command line and a TOML file.
var configWord = regexp.MustCompile(`^[A-Za-z0-9_.-]{0,64}$`)

// IsConfigWord reports whether s may be a ThinkingLevel or ServiceTier.
func IsConfigWord(s string) bool { return configWord.MatchString(s) }

// Validate rejects values unsafe for a harness config or command line.
func (c RunConfig) Validate() error {
	if c.Endpoint == nil {
		return errors.New("endpoint is required")
	}
	if err := c.Endpoint.Validate(); err != nil {
		return err
	}
	if !configWord.MatchString(c.ThinkingLevel) {
		return fmt.Errorf("thinking_level %q must match %s", c.ThinkingLevel, configWord)
	}
	if !configWord.MatchString(c.ServiceTier) {
		return fmt.Errorf("service_tier %q must match %s", c.ServiceTier, configWord)
	}
	for name, server := range c.MCPServers {
		switch {
		case server.Type != MCPLocal && server.Type != MCPRemote:
			return fmt.Errorf("mcp server %q has unknown type %q", name, server.Type)
		case server.Type == MCPLocal && len(server.Command) == 0:
			return fmt.Errorf("mcp server %q has no command", name)
		}
	}
	return nil
}

// WebToolsOff is the RunConfig.WebTools value that turns built-in web tools off.
const WebToolsOff = "off"

// MCPServer is MCPRemote (URL, Headers) or MCPLocal (Command, Env).
type MCPServer struct {
	Type      string            `json:"type"`
	Transport string            `json:"transport,omitempty"`
	URL       string            `json:"url,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Command   []string          `json:"command,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
}

// Session describes a session.
type Session struct {
	ID      string `json:"id"`
	Workdir string `json:"workdir"`
	Agent   string `json:"agent,omitempty"`
	Busy    bool   `json:"busy"`
	// Turn is the latest turn, nil before the first prompt.
	Turn *Turn `json:"turn,omitempty"`
	// Workspace is the latest workspace preparation, nil before the first.
	Workspace *Workspace `json:"workspace,omitempty"`
}

// WorkspaceRequest has the agent server clone each repository, or fetch it
// when its directory already holds a clone. It stops at the first failure.
type WorkspaceRequest struct {
	Repos []Repo `json:"repos"`
}

// Repo is checked out into Dir, one directory name under the workdir (see
// IsRepoDir); an empty Dir is the workdir itself, for a sole repository.
type Repo struct {
	URL string `json:"url"`
	Ref string `json:"ref,omitempty"`
	Dir string `json:"dir,omitempty"`
}

// IsRepoDir reports whether dir is one directory name under the workdir that
// does not collide with a sole repository's .git or the server's .clone.*
// temporary directories.
func IsRepoDir(dir string) bool {
	return filepath.IsLocal(dir) && !strings.ContainsAny(dir, `/\`) && dir != "." && dir != ".git" && !strings.HasPrefix(dir, ".clone.")
}

// Workspace states.
const (
	WorkspacePreparing = "preparing"
	WorkspaceReady     = "ready"
	WorkspaceFailed    = "failed"
)

// Workspace is the outcome of a workspace preparation. Notices name the
// repositories it skipped and the fetches that failed.
type Workspace struct {
	State   string   `json:"state"`
	Error   string   `json:"error,omitempty"`
	Notices []string `json:"notices,omitempty"`
}

// Turn is the state of a session's latest turn.
type Turn struct {
	PromptID string `json:"prompt_id"`
	Running  bool   `json:"running"`
	// End is the turn's terminal event, without Raw, once it ended. Its ID is
	// empty when the event itself could not be persisted to the event log.
	End *Event `json:"end,omitempty"`
}

// PromptRequest starts a turn. ID is chosen by the client: resending the
// current turn's ID is a no-op, so an ambiguous send can be retried safely.
type PromptRequest struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// LatestEventResponse has an empty ID for a session without events.
type LatestEventResponse struct {
	ID string `json:"id"`
}

// EventKind classifies an event.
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

// StreamKeepalive is how often the event stream sends a keepalive while idle.
const StreamKeepalive = 15 * time.Second
