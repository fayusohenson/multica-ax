// Package journal is the crash-recovery store: one durable Run row per
// Multica task run, plus actor activity used by the TTL reaper. Backends are
// SQLite (default) and PostgreSQL.
package journal

import (
	"context"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// RunStatus is the lifecycle state of a run.
type RunStatus string

// PendingSubmit is an in-flight prompt submission, journaled before the send
// so a restart can tell from the session's turn whether it landed.
type PendingSubmit struct {
	// PromptID is the agentapi prompt ID the send carries.
	PromptID string `json:"prompt_id"`
}

// Run is the durable journal record for a single Multica run. The fields
// tagged "-" are the queried columns; the rest is stored as one JSON document.
type Run struct {
	ID string `json:"-"` // Multica task ID
	// Kind is a multicaclient task kind.
	Kind        string `json:"kind"`
	WorkspaceID string `json:"workspace_id"`
	AgentID     string `json:"agent_id"`
	Profile     string `json:"profile"`
	Fingerprint string `json:"-"` // task-spec hash; a mismatch replaces the task
	ActorName   string `json:"-"`
	// Endpoint, Model and Vendor are the run's resolved model, after any
	// default substitution; Vendor is the provider Multica prices it under.
	Endpoint string `json:"endpoint"`
	Model    string `json:"model"`
	Vendor   string `json:"vendor"`
	// ProviderSessionID lets a restarted reconciler re-attach to the session.
	ProviderSessionID string `json:"provider_session_id,omitempty"`
	IssueRevision     string `json:"issue_revision,omitempty"` // revision marker from claim; sent with status transitions
	EventCursor       string `json:"event_cursor,omitempty"`   // last SSE event ID posted to Multica
	// FinalText is the final assistant answer, persisted with the terminal
	// cursor so a crash during finalization keeps the outcome.
	FinalText     string         `json:"final_text,omitempty"`
	PendingSubmit *PendingSubmit `json:"pending_submit,omitempty"`
	Deadline      time.Time      `json:"deadline"`
	Status        RunStatus      `json:"-"`
	UpdatedAt     time.Time      `json:"-"`
	// Usage accumulates the run's terminal-event usage, each written with the
	// cursor past its event so a replay never counts it twice.
	Usage []agentapi.Usage `json:"usage,omitempty"`
	// TurnCompleted means FinalText holds a completed turn's answer, even
	// while a follow-up turn moved the run back to submitting or streaming.
	TurnCompleted bool `json:"turn_completed,omitempty"`
	// UsageReported means the run's terminal usage report reached Multica,
	// which adds every non-snapshot report to its usage metrics.
	UsageReported bool `json:"usage_reported,omitempty"`
}

// Store is the persistence interface for the run journal.
type Store interface {
	// CreateRun inserts a run; a duplicate ID is an error.
	CreateRun(ctx context.Context, r Run) error
	// UpdateRun applies fn to the stored run in one read-modify-write
	// transaction. fn's error is returned verbatim and nothing is written. fn
	// must not call the store: SQLite's single connection would deadlock.
	UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error
	// Run returns the run with id, or sql.ErrNoRows.
	Run(ctx context.Context, id string) (Run, error)
	// RunsByStatus returns runs in any of statuses, ordered by updated_at, id.
	RunsByStatus(ctx context.Context, statuses ...RunStatus) ([]Run, error)
	// LatestReadyRunByActor returns the most recently updated run for an actor
	// that journaled a ready task (a fingerprint); ok is false when there is
	// none.
	LatestReadyRunByActor(ctx context.Context, actorName string) (r Run, ok bool, err error)
	// TouchActor upserts an actor's last-activity time.
	TouchActor(ctx context.Context, actorName string, at time.Time) error
	// StaleActors returns, sorted, the actors last active strictly before before.
	StaleActors(ctx context.Context, before time.Time) ([]string, error)
	// Actors returns, sorted, every actor with an activity row.
	Actors(ctx context.Context) ([]string, error)
	// DeleteActorActivity removes an actor's activity row, if any.
	DeleteActorActivity(ctx context.Context, actorName string) error
	// PruneRuns deletes runs in one of the terminal statuses last updated
	// before before, except each actor's LatestReadyRunByActor run while the
	// actor has an activity row. It returns how many it deleted.
	PruneRuns(ctx context.Context, before time.Time, terminal ...RunStatus) (int, error)
	// Ping reports whether the database is reachable.
	Ping(ctx context.Context) error
	// Close releases the store. It must not run concurrently with other calls.
	Close() error
}
