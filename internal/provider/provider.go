// Package provider defines the agent abstraction the orchestrator drives: a
// session inside an actor with a resumable event stream and the few
// operations a run needs. internal/provider/agentclient implements it over
// the agentapi protocol.
package provider

import (
	"context"
	"errors"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// RunConfig is the per-run agent configuration a session applies.
type RunConfig = agentapi.RunConfig

// MCPServer is one MCP server in a RunConfig.
type MCPServer = agentapi.MCPServer

// Usage is the token usage of one model during a turn.
type Usage = agentapi.Usage

// ErrSessionClosed is returned by every Session method after Close.
var ErrSessionClosed = errors.New("provider: session is closed")

// ErrSessionGone is returned by Provider.Attach, Session.Events and
// Session.WaitIdle when the server has no such session, so callers start a
// fresh one instead of retrying.
var ErrSessionGone = errors.New("provider: session is gone")

// ErrAgentUnreachable is returned by Session.Events when the route to the
// agent server answered but the agent server did not, e.g. it exited inside a
// running actor.
var ErrAgentUnreachable = errors.New("provider: agent server unreachable")

// ErrCursorAhead is returned by Session.Events when sinceID is past the end of
// the session's events: the server lost events the client saw, so the client
// must reset its cursor.
var ErrCursorAhead = errors.New("provider: event cursor is past the end of the session's events")

// ErrFileUnavailable is returned by Session.FileContent when the file does not
// exist or may not be read. Unlike a transfer failure it is not retried.
var ErrFileUnavailable = errors.New("provider: file not available")

// EventKind classifies one provider event for transcript rendering.
type EventKind string

// Event kinds.
const (
	EventToolCall    EventKind = "tool_call"
	EventToolResult  EventKind = "tool_result"
	EventMessagePart EventKind = "message_part"
	// EventThinking is a reasoning part. It is posted on its own and never
	// joins the final answer text.
	EventThinking EventKind = "thinking"
	EventTurnEnd  EventKind = "turn_end"
	EventError    EventKind = "error"
)

// Event is one normalized provider event.
type Event struct {
	// ID is the provider event ID and the resume cursor for Session.Events.
	ID   string
	Kind EventKind
	Text string
	// Files lists the files a successful tool returned; the orchestrator
	// uploads them as artifacts.
	Files     []FileRef
	Timestamp time.Time
	// Cancelled marks a terminal EventError that is a cancellation rather
	// than a failure.
	Cancelled bool
	// Tool is the tool name for tool events, empty when unknown.
	Tool string
	// CallID pairs a tool call with its result.
	CallID string
	// Input is the decoded tool input for EventToolCall.
	Input any
	// Usage lists per-model token usage on a terminal event, when the
	// harness reports it.
	Usage []Usage
}

// FileRef is one file a tool produced.
type FileRef struct {
	URI  string
	MIME string
	Name string
}

// SessionOpts configures one provider session.
type SessionOpts struct {
	// Model is a provider-specific model reference.
	Model string
	// Agents lists the requested agent IDs; providers that accept a single
	// agent use the first.
	Agents  []string
	Workdir string
}

// Message is one session message, used to resolve ambiguous prompt
// submissions.
type Message struct {
	ID string
	// Role is "user" or "assistant".
	Role      string
	Text      string
	Timestamp time.Time
}

// Session is one live provider session inside an actor.
type Session interface {
	// SessionID is the provider-side session identifier.
	SessionID() string

	// SendPrompt starts a turn and returns its message ID once the turn is
	// admitted. Output arrives on Events.
	SendPrompt(ctx context.Context, text string) (messageID string, err error)

	// Events streams session events after sinceID. The channel closes when ctx
	// is cancelled or the stream ends.
	Events(ctx context.Context, sinceID string) (<-chan Event, error)

	// LatestEventID returns the current end of the event log, or "" when
	// there are no events. A run uses it as the baseline before prompting.
	LatestEventID(ctx context.Context) (string, error)

	// History returns the session's messages in server order.
	History(ctx context.Context) ([]Message, error)

	// Abort interrupts the active turn; aborting an idle session is not an
	// error.
	Abort(ctx context.Context) error

	// FileContent reads one file relative to the session workdir.
	FileContent(ctx context.Context, path string) ([]byte, error)

	// WriteFile writes one file relative to the session workdir, creating
	// parent directories.
	WriteFile(ctx context.Context, path string, data []byte) error

	// Configure applies the per-run configuration; call it between turns.
	Configure(ctx context.Context, cfg RunConfig) error

	// Close releases the session handle without affecting the actor.
	Close(ctx context.Context) error

	// WaitIdle blocks until no execution is active. Recovery uses it to detect
	// a turn that ended while the bridge was down, since the event stream does
	// not replay its terminal event.
	WaitIdle(ctx context.Context) error
}

// Provider starts provider sessions inside an actor.
type Provider interface {
	// Name is the provider profile name.
	Name() string
	// Start creates a session.
	Start(ctx context.Context, opts SessionOpts) (Session, error)
	// Attach binds to an existing session without creating one; the server
	// reports its workdir.
	Attach(ctx context.Context, sessionID string) (Session, error)
}
