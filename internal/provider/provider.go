// Package provider defines the narrow agent-CLI abstraction the orchestrator
// drives. A provider starts one server-mode session inside an actor and
// exposes a durable, resumable event stream plus the few operations a run
// needs (prompt, abort, diff, file content, close).
//
// The orchestrator depends only on this package, never on a concrete CLI. The
// first implementation is OpenCode V2 (internal/provider/opencode).
package provider

import (
	"context"
	"errors"
	"time"
)

// ErrSessionClosed is returned by every Session method after Close.
var ErrSessionClosed = errors.New("provider: session is closed")

// ErrSessionGone is returned by Provider.Attach when the referenced session
// no longer exists on the provider server (HTTP 404): re-attaching can never
// succeed, so callers fall back to starting a fresh session instead of
// retrying.
var ErrSessionGone = errors.New("provider: session is gone")

// ErrFileUnavailable is returned by Session.FileContent when the provider
// refuses to serve the requested path: the file does not exist or the session
// is not allowed to read it. It is terminal (never retried) and distinct from
// a transient transfer failure.
var ErrFileUnavailable = errors.New("provider: file not available")

// EventKind classifies one provider event for transcript rendering.
type EventKind string

const (
	// EventToolCall is a tool invocation starting.
	EventToolCall EventKind = "tool_call"
	// EventToolResult is a tool invocation succeeding or failing.
	EventToolResult EventKind = "tool_result"
	// EventMessagePart is a completed assistant text part.
	EventMessagePart EventKind = "message_part"
	// EventThinking is a completed assistant reasoning part. It posts as its
	// own "thinking" transcript type (the shape Multica's own daemon posts)
	// and never joins the final text: thinking is not the answer.
	EventThinking EventKind = "thinking"
	// EventTurnEnd is the terminal event of a successful turn.
	EventTurnEnd EventKind = "turn_end"
	// EventError is a terminal run error reported by the provider.
	EventError EventKind = "error"
	// EventPermission is a permission request (ephemeral where supported).
	EventPermission EventKind = "permission"
)

// Event is one normalized provider event.
type Event struct {
	// ID is the provider event ID. For OpenCode V2 it is the durable
	// per-session sequence rendered as a decimal string, which is also the
	// resume cursor accepted by Session.Events.
	ID   string
	Kind EventKind
	// Text is the event's human-readable payload; its exact shape depends on
	// Kind (see the provider's extraction document).
	Text string
	// Files lists the files a successful tool returned (OpenCode
	// session.tool.success content blocks of type "file"). They are the
	// artifact signal: the orchestrator reads each URI through
	// Session.FileContent and uploads it to Multica.
	Files []FileRef
	// Timestamp is the provider's event creation time.
	Timestamp time.Time
	// Raw is the original provider payload, for diagnostics only. Callers must
	// not parse it; the normalized fields are the contract.
	Raw []byte
	// Cancelled marks a terminal EventError that is a cancellation
	// (session.execution.interrupted) rather than a run failure. The reason is
	// one of user, shutdown, superseded, inactivity.
	Cancelled bool
	// Tool is the tool name for tool events (from session.tool.input.started,
	// the only durable OpenCode event that names the tool). Empty when the
	// provider could not observe it.
	Tool string
	// CallID is the provider tool-call identity, so a transcript consumer can
	// pair tool_use with its tool_result (Multica's own daemon posts the same
	// pairing on its TaskMessageData).
	CallID string
	// Input is the decoded tool-call input object for EventToolCall.
	Input any
}

// FileRef is one file a tool produced, referenced by its provider URI.
type FileRef struct {
	// URI is the provider-side file reference (a workspace path in OpenCode V2).
	URI  string
	MIME string
	Name string
}

// SessionOpts configures one provider session.
type SessionOpts struct {
	// Model is a provider-specific model reference (OpenCode: provider/id#variant).
	Model string
	// Agents lists the requested agent IDs. OpenCode V2 session creation
	// accepts a single agent; providers use the first entry.
	Agents []string
	// Workdir is the session's working directory (OpenCode's location).
	Workdir string
}

// Message is one projected session message used to resolve ambiguous prompts.
type Message struct {
	ID string
	// Role is "user" or "assistant". Other projected message types are skipped.
	Role string
	// Text is the user prompt text or the concatenated assistant text blocks.
	Text      string
	Timestamp time.Time
}

// Session is one live provider session inside an actor.
type Session interface {
	// SessionID is the provider-side session identifier.
	SessionID() string

	// SendPrompt starts an async turn and returns the provider-side message ID
	// used by ambiguous-submission recovery (search session history for this
	// ID/text). It returns once the turn is admitted, not when it finishes;
	// final text arrives on Events.
	SendPrompt(ctx context.Context, text string) (messageID string, err error)

	// Events streams session events. sinceID resumes from a prior Event.ID so a
	// restarted reconciler can re-attach mid-turn without replaying
	// already-reported transcripts. The channel closes on context cancellation
	// or when the provider stream ends.
	Events(ctx context.Context, sinceID string) (<-chan Event, error)

	// LatestEventID returns the current end of the session's durable event log
	// as a decimal cursor, or "" when the session has no events yet. It is a
	// cheap "current end" query: a run uses it as the baseline before sending a
	// prompt so the prompt's events are the only ones streamed. It never
	// replays event history.
	LatestEventID(ctx context.Context) (string, error)

	// History returns the session's current projected messages in server order.
	// Task 7 uses it to resolve an ambiguous SendPrompt without resending.
	History(ctx context.Context) ([]Message, error)

	// Abort interrupts an active turn. An idle no-op is not an error.
	Abort(ctx context.Context) error

	// Diff returns the raw session diff for artifact/log use.
	Diff(ctx context.Context) ([]byte, error)

	// FileContent reads one file relative to the session workdir.
	FileContent(ctx context.Context, path string) ([]byte, error)

	// WriteFile writes one file relative to the session workdir, creating
	// parent directories. It materializes per-run agent configuration
	// (skills, MCP servers) into the actor workspace. ErrFileUnavailable is
	// never returned: a write creates what it needs.
	WriteFile(ctx context.Context, path string, data []byte) error

	// Close disposes the provider-side session handle. It is non-destructive:
	// the actor is suspended/resumed by the orchestrator.
	Close(ctx context.Context) error

	// WaitIdle blocks until the session's agent loop is idle, returning
	// immediately when no execution is active. Recovery uses it to
	// distinguish a turn that is still running (budget expires) from one that
	// ended while the bridge was down (returns): the live event stream cannot
	// replay, so an already-settled turn's terminal event never arrives.
	WaitIdle(ctx context.Context) error
}

// Provider starts provider sessions inside an actor.
type Provider interface {
	// Name is the provider profile name.
	Name() string
	// Start creates a session and returns it.
	Start(ctx context.Context, opts SessionOpts) (Session, error)
	// Attach binds to an existing provider session by ID. It validates the
	// session exists and returns a Session whose Workdir comes from the
	// session's location (opts.Workdir is a fallback when the server omits it).
	// It never creates a session.
	Attach(ctx context.Context, sessionID string, opts SessionOpts) (Session, error)
}
