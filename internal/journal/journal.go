// Package journal is the crash-recovery store: one durable Run row per
// Multica task run, plus actor activity used by the TTL reaper. Backends are
// SQLite (default) and PostgreSQL.
package journal

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// Run kinds. They are untyped so they compare directly against both plain
// strings (multicaclient.Task.Kind) and RunKind.
const (
	RunKindIssue = "issue"
	RunKindChat  = "chat"
	RunKindSquad = "squad"
	// RunKindQuickCreate is a one-shot run that creates an issue from a
	// quick-create prompt. The value is also its task-name entity type.
	RunKindQuickCreate = "quick-create"
	// RunKindAutopilot is a run-only autopilot run and RunKindDoc a doc
	// discussion run; neither has an issue. The values are task-name entity types.
	RunKindAutopilot = "autopilot"
	RunKindDoc       = "doc"
)

// RunKind is the category of a Multica run.
type RunKind string

// RunStatus is the lifecycle state of a run.
type RunStatus string

// PendingSubmit is an in-flight prompt submission, persisted so the run can be
// recovered after a crash or an ambiguous network result.
type PendingSubmit struct {
	PendingID     string // client-side idempotency ULID, recorded before the call
	ProviderMsgID string // provider message ID, once SendPrompt returned one
	Text          string // exact prompt text, for search-based recovery
	SentAt        time.Time
}

// Run is the durable journal record for a single Multica run.
type Run struct {
	ID          string // Multica run ID
	TaskID      string
	Kind        RunKind
	WorkspaceID string
	AgentID     string
	Profile     string
	Fingerprint string // task-spec hash; a mismatch replaces the task
	ActorName   string
	// ProviderSessionID lets a restarted reconciler re-attach to the session.
	ProviderSessionID string
	// BootstrapDone is only a skip hint: the clone prompt is sent before it is
	// set, so the clone command itself must be idempotent.
	BootstrapDone bool
	IssueRevision string // revision marker from claim; sent with status transitions
	EventCursor   string // last SSE event ID posted to Multica
	// FinalText is the final assistant answer, persisted with the terminal
	// cursor so a crash during finalization keeps the outcome.
	FinalText string
	// CrashRetries is no longer written (crashed turns are not retried); the
	// column stays for schema compatibility.
	CrashRetries  int
	PendingSubmit *PendingSubmit
	Payload       json.RawMessage // task content, always stored sanitized
	Deadline      time.Time
	Status        RunStatus
	UpdatedAt     time.Time
	// Usage accumulates the run's terminal-event usage, each written with the
	// cursor past its event so a replay never counts it twice.
	Usage []agentapi.Usage
	// TurnCompleted means FinalText holds a completed turn's answer, even
	// while a follow-up turn moved the run back to submitting or streaming.
	TurnCompleted bool
	// UsageReported means the run's terminal usage report reached Multica,
	// which adds every non-snapshot report to its usage metrics.
	UsageReported bool
}

// Store is the persistence interface for the run journal.
type Store interface {
	// CreateRun inserts a run; a duplicate ID is an error.
	CreateRun(ctx context.Context, r Run) error
	// UpdateRun applies fn to the stored run in one read-modify-write
	// transaction. fn's error is returned verbatim and nothing is written.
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

// runColumnDefs defines the runs table for both backends; every schema and
// statement is derived from it so they cannot drift. The payload column's
// type is backend-specific and left empty here.
var runColumnDefs = []struct{ name, ddl string }{
	{"id", "TEXT PRIMARY KEY"},
	{"task_id", "TEXT NOT NULL"},
	{"kind", "TEXT NOT NULL"},
	{"workspace_id", "TEXT NOT NULL"},
	{"agent_id", "TEXT NOT NULL"},
	{"profile", "TEXT NOT NULL"},
	{"fingerprint", "TEXT NOT NULL"},
	{"actor_name", "TEXT NOT NULL"},
	{"provider_session_id", "TEXT NOT NULL DEFAULT ''"},
	{"bootstrap_done", "INTEGER NOT NULL DEFAULT 0"},
	{"issue_revision", "TEXT NOT NULL DEFAULT ''"},
	{"status", "TEXT NOT NULL"},
	{"event_cursor", "TEXT NOT NULL DEFAULT ''"},
	{"final_text", "TEXT NOT NULL DEFAULT ''"},
	{"crash_retries", "INTEGER NOT NULL DEFAULT 0"},
	{"pending_submit", "TEXT NOT NULL DEFAULT ''"},
	{"payload", ""},
	{"deadline", "TEXT NOT NULL"},
	{"updated_at", "TEXT NOT NULL"},
	{"usage", "TEXT NOT NULL DEFAULT ''"},
	{"turn_completed", "INTEGER NOT NULL DEFAULT 0"},
	{"usage_reported", "INTEGER NOT NULL DEFAULT 0"},
}

var runColumns = func() []string {
	names := make([]string, len(runColumnDefs))
	for i, d := range runColumnDefs {
		names[i] = d.name
	}
	return names
}()

var runColumnList = strings.Join(runColumns, ", ")

// placeholder renders the i-th (0-based) bind parameter in a SQL dialect.
type placeholder func(i int) string

func questionPh(int) string { return "?" }

func dollarPh(i int) string { return fmt.Sprintf("$%d", i+1) }

// schemaDDL returns the CREATE statements for a backend whose binary column
// type is binaryType.
func schemaDDL(binaryType string) string {
	cols := make([]string, len(runColumnDefs))
	for i, d := range runColumnDefs {
		ddl := d.ddl
		if ddl == "" {
			ddl = binaryType + " NOT NULL"
		}
		cols[i] = d.name + " " + ddl
	}
	return `
CREATE TABLE IF NOT EXISTS runs (
  ` + strings.Join(cols, ", ") + `);
CREATE INDEX IF NOT EXISTS runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS runs_actor ON runs(actor_name);
CREATE TABLE IF NOT EXISTS actor_activity (
  actor_name TEXT PRIMARY KEY, last_active TEXT NOT NULL);
`
}

// addMissingRunColumns adds the runColumnDefs columns a journal from an older
// build lacks; each has a default, so older builds still read the table.
// addColumn is the dialect's ALTER TABLE ... ADD COLUMN prefix.
func addMissingRunColumns(ctx context.Context, db *sql.DB, addColumn string) error {
	rows, err := db.QueryContext(ctx, `SELECT * FROM runs LIMIT 0`)
	if err != nil {
		return fmt.Errorf("journal: read run columns: %w", err)
	}
	have, err := rows.Columns()
	_ = rows.Close()
	if err != nil {
		return fmt.Errorf("journal: read run columns: %w", err)
	}
	for _, d := range runColumnDefs {
		if slices.Contains(have, d.name) {
			continue
		}
		if _, err := db.ExecContext(ctx, addColumn+d.name+" "+d.ddl); err != nil {
			return fmt.Errorf("journal: add run column %s: %w", d.name, err)
		}
	}
	return nil
}

// schemaVersion is the journal schema this build writes. A journal created
// before versioning reads as 0 and has the version 1 schema.
const schemaVersion = 1

// checkSchemaVersion rejects a journal written by a newer schema.
func checkSchemaVersion(v int) error {
	if v > schemaVersion {
		return fmt.Errorf("journal: schema version %d is newer than this build supports (%d); upgrade multica-ax", v, schemaVersion)
	}
	return nil
}

// runStatements are the run queries rendered for one SQL dialect.
type runStatements struct {
	insert, update, selectByID, latestReadyByActor string
}

func newRunStatements(ph placeholder) runStatements {
	values := make([]string, len(runColumns))
	for i := range values {
		values[i] = ph(i)
	}
	// id is the WHERE key of the update and is bound last.
	sets := make([]string, len(runColumns)-1)
	for i, c := range runColumns[1:] {
		sets[i] = c + "=" + ph(i)
	}
	return runStatements{
		insert:             fmt.Sprintf("INSERT INTO runs (%s) VALUES (%s)", runColumnList, strings.Join(values, ", ")),
		update:             fmt.Sprintf("UPDATE runs SET %s WHERE id=%s", strings.Join(sets, ", "), ph(len(sets))),
		selectByID:         fmt.Sprintf("SELECT %s FROM runs WHERE id=%s", runColumnList, ph(0)),
		latestReadyByActor: fmt.Sprintf("SELECT %s FROM runs WHERE actor_name=%s AND fingerprint<>'' ORDER BY updated_at DESC, id DESC LIMIT 1", runColumnList, ph(0)),
	}
}

// encodedRun holds a run's JSON-encoded columns.
type encodedRun struct{ pending, usage string }

// runArgs returns r's column values in runColumns order.
func runArgs(r *Run, enc encodedRun) []any {
	return []any{
		r.ID, r.TaskID, string(r.Kind), r.WorkspaceID, r.AgentID, r.Profile,
		r.Fingerprint, r.ActorName, r.ProviderSessionID, boolInt(r.BootstrapDone),
		r.IssueRevision, string(r.Status), r.EventCursor, r.FinalText, r.CrashRetries, enc.pending,
		[]byte(r.Payload), timeStr(r.Deadline), timeStr(r.UpdatedAt), enc.usage, boolInt(r.TurnCompleted),
		boolInt(r.UsageReported),
	}
}

// prepareRun sanitizes the payload, normalizes UpdatedAt (defaulting to now)
// and returns the JSON-encoded columns.
func prepareRun(r *Run) (encodedRun, error) {
	r.Payload = SanitizePayload(r.Payload)
	if r.UpdatedAt.IsZero() {
		r.UpdatedAt = time.Now()
	}
	r.UpdatedAt = r.UpdatedAt.UTC()
	pending, err := marshalPending(r.PendingSubmit)
	if err != nil {
		return encodedRun{}, err
	}
	usage, err := marshalUsage(r.Usage)
	if err != nil {
		return encodedRun{}, err
	}
	return encodedRun{pending: pending, usage: usage}, nil
}

// runExecutor is satisfied by *sql.Conn and *sql.Tx.
type runExecutor interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// updateRunInTx is the SELECT, fn, UPDATE core of UpdateRun. The caller owns
// the transaction; sql.ErrNoRows and fn's error are returned unwrapped.
func updateRunInTx(ctx context.Context, ex runExecutor, selectStmt, updateStmt, id string, fn func(r *Run) error) error {
	r, err := scanRun(ex.QueryRowContext(ctx, selectStmt, id))
	if err != nil {
		return err
	}
	if err := fn(&r); err != nil {
		return err
	}
	r.UpdatedAt = time.Now()
	enc, err := prepareRun(&r)
	if err != nil {
		return err
	}
	// Bind the original id for the WHERE clause, even if fn changed r.ID.
	args := append(runArgs(&r, enc)[1:], id)
	if _, err := ex.ExecContext(ctx, updateStmt, args...); err != nil {
		return fmt.Errorf("journal: update run: %w", err)
	}
	return nil
}

// reader implements the read-only Store methods both backends share.
type reader struct {
	db    *sql.DB
	stmts runStatements
	ph    placeholder
}

// Run implements Store.
func (s *reader) Run(ctx context.Context, id string) (Run, error) {
	return scanRun(s.db.QueryRowContext(ctx, s.stmts.selectByID, id))
}

// LatestReadyRunByActor implements Store.
func (s *reader) LatestReadyRunByActor(ctx context.Context, actorName string) (Run, bool, error) {
	r, err := scanRun(s.db.QueryRowContext(ctx, s.stmts.latestReadyByActor, actorName))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, fmt.Errorf("journal: latest run by actor: %w", err)
	}
	return r, true, nil
}

// RunsByStatus implements Store.
func (s *reader) RunsByStatus(ctx context.Context, statuses ...RunStatus) ([]Run, error) {
	if len(statuses) == 0 {
		return []Run{}, nil
	}
	args := make([]any, len(statuses))
	placeholders := make([]string, len(statuses))
	for i, st := range statuses {
		args[i] = string(st)
		placeholders[i] = s.ph(i)
	}
	query := fmt.Sprintf("SELECT %s FROM runs WHERE status IN (%s) ORDER BY updated_at, id",
		runColumnList, strings.Join(placeholders, ", "))

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("journal: query by status: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("journal: iterate by status: %w", err)
	}
	return out, nil
}

// touchActor upserts an actor's activity. The ON CONFLICT clause is valid in
// both SQLite and PostgreSQL.
func touchActor(ctx context.Context, db *sql.DB, actorName string, at time.Time, ph placeholder) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO actor_activity (actor_name, last_active) VALUES (`+ph(0)+`, `+ph(1)+`)
		ON CONFLICT(actor_name) DO UPDATE SET last_active=excluded.last_active`,
		actorName, timeStr(at))
	if err != nil {
		return fmt.Errorf("journal: touch actor: %w", err)
	}
	return nil
}

// StaleActors implements Store.
func (s *reader) StaleActors(ctx context.Context, before time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT actor_name FROM actor_activity WHERE last_active < `+s.ph(0)+` ORDER BY actor_name`,
		timeStr(before))
	if err != nil {
		return nil, fmt.Errorf("journal: stale actors: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("journal: scan stale actor: %w", err)
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("journal: iterate stale actors: %w", err)
	}
	return out, nil
}

// pruneRuns implements Store.PruneRuns for both backends. The kept run is the
// one LatestReadyRunByActor returns, so a resumable task keeps its session.
func pruneRuns(ctx context.Context, db *sql.DB, ph placeholder, before time.Time, terminal []RunStatus) (int, error) {
	if len(terminal) == 0 {
		return 0, nil
	}
	args := make([]any, 0, len(terminal)+1)
	placeholders := make([]string, len(terminal))
	for i, st := range terminal {
		args = append(args, string(st))
		placeholders[i] = ph(i)
	}
	args = append(args, timeStr(before))
	res, err := db.ExecContext(ctx, `
		DELETE FROM runs WHERE status IN (`+strings.Join(placeholders, ", ")+`) AND updated_at < `+ph(len(terminal))+`
		AND id NOT IN (
			SELECT r.id FROM runs r
			WHERE r.fingerprint <> ''
			AND EXISTS (SELECT 1 FROM actor_activity a WHERE a.actor_name = r.actor_name)
			AND NOT EXISTS (
				SELECT 1 FROM runs n
				WHERE n.actor_name = r.actor_name AND n.fingerprint <> ''
				AND (n.updated_at > r.updated_at OR (n.updated_at = r.updated_at AND n.id > r.id))))`,
		args...)
	if err != nil {
		return 0, fmt.Errorf("journal: prune runs: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("journal: prune runs: %w", err)
	}
	return int(n), nil
}

func deleteActorActivity(ctx context.Context, db *sql.DB, actorName string, ph placeholder) error {
	if _, err := db.ExecContext(ctx,
		`DELETE FROM actor_activity WHERE actor_name = `+ph(0), actorName); err != nil {
		return fmt.Errorf("journal: delete actor activity: %w", err)
	}
	return nil
}

// Ping implements Store. A nil db is a closed store.
func (s *reader) Ping(ctx context.Context) error {
	if s.db == nil {
		return errors.New("journal: ping: store is closed")
	}
	return s.db.PingContext(ctx)
}

// scanRun decodes one runs row (from *sql.Row or *sql.Rows).
func scanRun(scanner interface{ Scan(dest ...any) error }) (Run, error) {
	var (
		r                            Run
		kind, status, pending, usage string
		payload                      []byte
		bootstrapDone, turnCompleted int
		usageReported                int
		deadlineRaw, updatedRaw      string
	)
	err := scanner.Scan(&r.ID, &r.TaskID, &kind, &r.WorkspaceID, &r.AgentID,
		&r.Profile, &r.Fingerprint, &r.ActorName, &r.ProviderSessionID,
		&bootstrapDone, &r.IssueRevision, &status, &r.EventCursor, &r.FinalText,
		&r.CrashRetries, &pending, &payload, &deadlineRaw, &updatedRaw, &usage, &turnCompleted, &usageReported)
	if err != nil {
		return Run{}, err
	}
	r.Kind = RunKind(kind)
	r.Status = RunStatus(status)
	r.BootstrapDone = bootstrapDone != 0
	r.TurnCompleted = turnCompleted != 0
	r.UsageReported = usageReported != 0
	r.Payload = json.RawMessage(payload)
	if usage != "" {
		if err := json.Unmarshal([]byte(usage), &r.Usage); err != nil {
			return Run{}, fmt.Errorf("journal: decode usage: %w", err)
		}
	}

	if pending != "" {
		var ps PendingSubmit
		if err := json.Unmarshal([]byte(pending), &ps); err != nil {
			return Run{}, fmt.Errorf("journal: decode pending_submit: %w", err)
		}
		r.PendingSubmit = &ps
	}
	if r.Deadline, err = parseTime(deadlineRaw); err != nil {
		return Run{}, fmt.Errorf("journal: parse deadline: %w", err)
	}
	if r.UpdatedAt, err = parseTime(updatedRaw); err != nil {
		return Run{}, fmt.Errorf("journal: parse updated_at: %w", err)
	}
	return r, nil
}

func marshalPending(p *PendingSubmit) (string, error) {
	if p == nil {
		return "", nil
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("journal: marshal pending_submit: %w", err)
	}
	return string(b), nil
}

func marshalUsage(usage []agentapi.Usage) (string, error) {
	if len(usage) == 0 {
		return "", nil
	}
	b, err := json.Marshal(usage)
	if err != nil {
		return "", fmt.Errorf("journal: marshal usage: %w", err)
	}
	return string(b), nil
}

// timeFormat has fixed-width fractional seconds so stored TEXT sorts
// chronologically; RFC3339Nano trims trailing zeros (".1Z" > ".12Z").
const timeFormat = "2006-01-02T15:04:05.000000000Z07:00"

func timeStr(t time.Time) string { return t.UTC().Format(timeFormat) }

func parseTime(raw string) (time.Time, error) {
	t, err := time.Parse(timeFormat, raw)
	return t.UTC(), err
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// secretKeyRe matches JSON object keys that may hold credentials. It is an
// unanchored, case-insensitive substring match: deliberately conservative,
// so near-misses such as "tokenizer" are dropped too.
var secretKeyRe = regexp.MustCompile(`(?i)token|secret|credential|password|api[-_]?key`)

// SanitizePayload recursively drops every object key matching secretKeyRe.
// Invalid JSON yields `{}` so a malformed payload can never round-trip a
// credential verbatim.
func SanitizePayload(raw json.RawMessage) json.RawMessage {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return json.RawMessage(`{}`)
	}
	out, err := json.Marshal(sanitizeValue(v))
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return out
}

func sanitizeValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			if !secretKeyRe.MatchString(k) {
				out[k] = sanitizeValue(val)
			}
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = sanitizeValue(val)
		}
		return out
	default:
		return v
	}
}
