// Package journal is the crash-recovery store: one durable Run row per
// Multica task run, plus actor activity used by the TTL reaper. Backends are
// SQLite (default) and PostgreSQL.
package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

// Run kind values. Untyped string constants so they compare directly against
// multicaclient.Task.Kind (string) and RunKind-typed fields alike.
const (
	RunKindIssue = "issue"
	RunKindChat  = "chat"
	RunKindSquad = "squad"
)

// RunKind is the category of a Multica run.
type RunKind string

// RunStatus is the lifecycle state of a run.
type RunStatus string

// PendingSubmit captures the state of an in-flight prompt submission, persisted
// so a run can be recovered after a crash or ambiguous network result.
type PendingSubmit struct {
	// PendingID is the client-side ULID recorded before the network call (idempotency marker).
	PendingID string
	// ProviderMsgID is the provider's message ID, populated after a successful-or-ambiguous
	// SendPrompt returns; empty when the call never returned one.
	ProviderMsgID string
	Text          string // exact prompt text, for search-based recovery
	SentAt        time.Time
}

// Run is the durable journal record for a single Multica run.
type Run struct {
	ID          string // multica run ID
	TaskID      string
	Kind        RunKind
	WorkspaceID string
	AgentID     string
	Profile     string
	Fingerprint string // sha256(profile name + profile JSON + repo + branch)
	ActorName   string
	// ProviderSessionID is the provider-side session this run drives. It is
	// persisted so a restarted reconciler can Attach to the existing session
	// instead of creating a duplicate one.
	ProviderSessionID string
	// BootstrapDone records that this run's bootstrap clone prompt was sent.
	// The prompt side effect precedes this marker, so it is only a skip hint;
	// the clone command itself is idempotent to cover a crash in that gap.
	BootstrapDone bool
	IssueRevision string // revision marker from claim; sent with status transitions
	EventCursor   string // last SSE event id posted to Multica
	// FinalText is the assistant text assembled from the run's message_part
	// events. It is persisted with the terminal cursor at completion so a crash
	// in the finalization window still leaves the outcome recoverable.
	FinalText string
	// CrashRetries counts durable crash-recovery attempts for the run. The
	// orchestrator retries a crashed turn exactly once: a second crash fails
	// the run instead of looping forever across restarts.
	CrashRetries  int
	PendingSubmit *PendingSubmit
	Payload       json.RawMessage // sanitized task content (SanitizePayload applied)
	Deadline      time.Time
	Status        RunStatus
	UpdatedAt     time.Time
}

// runColumnDef is one runs-table column with its per-backend DDL type. Only
// the payload type differs (BLOB in SQLite, BYTEA in Postgres); all other
// types are shared.
type runColumnDef struct {
	name         string
	sqliteType   string
	postgresType string
}

// runColumnDefs is the single source of truth for the runs table: both
// backends' CREATE TABLE column lists and every INSERT/UPDATE/SELECT statement
// are derived from it, so the schemas and statements cannot drift apart.
var runColumnDefs = []runColumnDef{
	{"id", "TEXT PRIMARY KEY", "TEXT PRIMARY KEY"},
	{"task_id", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"kind", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"workspace_id", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"agent_id", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"profile", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"fingerprint", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"actor_name", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"provider_session_id", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"},
	{"bootstrap_done", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"},
	{"issue_revision", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"},
	{"status", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"event_cursor", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"},
	{"final_text", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"},
	{"crash_retries", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"},
	{"pending_submit", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"},
	{"payload", "BLOB NOT NULL", "BYTEA NOT NULL"},
	{"deadline", "TEXT NOT NULL", "TEXT NOT NULL"},
	{"updated_at", "TEXT NOT NULL", "TEXT NOT NULL"},
}

var runColumns = func() []string {
	names := make([]string, len(runColumnDefs))
	for i, d := range runColumnDefs {
		names[i] = d.name
	}
	return names
}()

func runColumnList() string { return strings.Join(runColumns, ", ") }

func columnDefs(pick func(runColumnDef) string) string {
	parts := make([]string, len(runColumnDefs))
	for i, d := range runColumnDefs {
		parts[i] = d.name + " " + pick(d)
	}
	return strings.Join(parts, ", ")
}

// setAssignments renders "col=ph" fragments for columns[1:]; id is excluded
// because it is the WHERE key, not re-assigned.
func setAssignments(ph func(i int) string) string {
	sets := make([]string, 0, len(runColumns)-1)
	for i, c := range runColumns[1:] {
		sets = append(sets, c+"="+ph(i))
	}
	return strings.Join(sets, ", ")
}

func questionPlaceholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

func numberedPlaceholders(n int) string {
	ph := make([]string, n)
	for i := range ph {
		ph[i] = fmt.Sprintf("$%d", i+1)
	}
	return strings.Join(ph, ", ")
}

// questionPh and dollarPh render the i-th (0-based) placeholder in each
// backend's dialect.
func questionPh(_ int) string { return "?" }

func dollarPh(i int) string { return fmt.Sprintf("$%d", i+1) }

// runArgs returns the runs-table column values in runColumns order, ready to
// bind to an INSERT. pending is marshalPending output; UPDATE sites append id
// via runUpdateArgs because id must not be re-assigned.
func runArgs(r *Run, pending any) []any {
	return []any{
		r.ID, r.TaskID, string(r.Kind), r.WorkspaceID, r.AgentID, r.Profile,
		r.Fingerprint, r.ActorName, r.ProviderSessionID, boolInt(r.BootstrapDone),
		r.IssueRevision, string(r.Status), r.EventCursor, r.FinalText, r.CrashRetries, pending,
		[]byte(r.Payload), timeStr(r.Deadline), timeStr(r.UpdatedAt),
	}
}

// runUpdateArgs returns the bind values for an UPDATE runs statement: the
// columns from task_id onward, then id again for the WHERE clause.
func runUpdateArgs(r *Run, pending any, id string) []any {
	return append(runArgs(r, pending)[1:], id)
}

// prepareRun defaults UpdatedAt to now (UTC) and marshals PendingSubmit; it is
// the shared prologue of both backends' CreateRun.
func prepareRun(r *Run) (string, error) {
	if r.UpdatedAt.IsZero() {
		r.UpdatedAt = time.Now().UTC()
	} else {
		r.UpdatedAt = r.UpdatedAt.UTC()
	}
	pending, err := marshalPending(r.PendingSubmit)
	if err != nil {
		return "", fmt.Errorf("journal: marshal pending_submit: %w", err)
	}
	return pending, nil
}

// runExecutor is the minimal executor an UpdateRun transaction runs on:
// *sql.Conn for SQLite (inside BEGIN IMMEDIATE), *sql.Tx for PostgreSQL.
type runExecutor interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// updateRunInTx is the shared core of both backends' UpdateRun: SELECT, fn,
// UPDATE. The caller owns the surrounding transaction (commit on nil, rollback
// otherwise), so sql.ErrNoRows flows to the caller unchanged.
func updateRunInTx(ctx context.Context, ex runExecutor, selectStmt, updateStmt, id string, fn func(r *Run) error) error {
	r, err := scanRun(ex.QueryRowContext(ctx, selectStmt, id))
	if err != nil {
		return err // sql.ErrNoRows flows to caller unchanged; deferred ROLLBACK
	}

	if err := fn(&r); err != nil {
		return err
	}

	r.UpdatedAt = time.Now().UTC()
	r.Payload = SanitizePayload(r.Payload)

	pending, err := marshalPending(r.PendingSubmit)
	if err != nil {
		return fmt.Errorf("journal: marshal pending_submit: %w", err)
	}

	if _, err := ex.ExecContext(ctx, updateStmt, runUpdateArgs(&r, pending, id)...); err != nil {
		return fmt.Errorf("journal: update run: %w", err)
	}
	return nil
}

// latestRunByActor is the shared body of both backends' LatestRunByActor.
func latestRunByActor(ctx context.Context, db *sql.DB, stmt, actorName string) (Run, bool, error) {
	r, err := scanRun(db.QueryRowContext(ctx, stmt, actorName))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, fmt.Errorf("journal: latest run by actor: %w", err)
	}
	return r, true, nil
}

// runsByStatus is the shared body of both backends' RunsByStatus.
func runsByStatus(ctx context.Context, db *sql.DB, statuses []RunStatus, ph func(i int) string) ([]Run, error) {
	if len(statuses) == 0 {
		return []Run{}, nil
	}
	args := make([]any, len(statuses))
	placeholders := make([]string, len(statuses))
	for i, st := range statuses {
		args[i] = string(st)
		placeholders[i] = ph(i)
	}
	query := fmt.Sprintf(`SELECT %s FROM runs
		WHERE status IN (%s) ORDER BY updated_at, id`,
		runColumnList(), strings.Join(placeholders, ", "))

	rows, err := db.QueryContext(ctx, query, args...)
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

// The actor_activity helpers below are the shared bodies of both backends'
// Store methods (ph renders the backend's placeholder). The ON CONFLICT DO
// UPDATE clause is valid in both: Postgres keywords and EXCLUDED are
// case-insensitive.

// touchActor upserts the last-activity timestamp for an actor, atomically.
func touchActor(ctx context.Context, db *sql.DB, actorName string, at time.Time, ph func(i int) string) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO actor_activity (actor_name, last_active) VALUES (`+ph(0)+`, `+ph(1)+`)
		ON CONFLICT(actor_name) DO UPDATE SET last_active=excluded.last_active`,
		actorName, timeStr(at))
	if err != nil {
		return fmt.Errorf("journal: touch actor: %w", err)
	}
	return nil
}

// staleActors returns the actor names whose recorded activity is strictly
// older than before, in deterministic order.
func staleActors(ctx context.Context, db *sql.DB, before time.Time, ph func(i int) string) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT actor_name FROM actor_activity WHERE last_active < `+ph(0)+` ORDER BY actor_name`,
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

// deleteActorActivity removes an actor's activity row. It is a no-op when the
// row is absent.
func deleteActorActivity(ctx context.Context, db *sql.DB, actorName string, ph func(i int) string) error {
	if _, err := db.ExecContext(ctx,
		`DELETE FROM actor_activity WHERE actor_name = `+ph(0), actorName); err != nil {
		return fmt.Errorf("journal: delete actor activity: %w", err)
	}
	return nil
}

// pingStore is the shared body of both backends' Ping. A nil db is a closed
// store, which is not ready.
func pingStore(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("journal: ping: store is closed")
	}
	return db.PingContext(ctx)
}

// currentTimestampLike is the SQL LIKE shape of a timestamp already stored in
// the current fixed-width format: every underscore matches exactly one
// character, so the pattern pins "date T time . nine fractional digits Z".
// Legacy RFC3339Nano values (no fractional part, or fewer than nine digits)
// do not match and are selected for rewriting.
const currentTimestampLike = "____-__-__T__:__:__._________Z"

// unmigratedRunTimestampsStmt and unmigratedActorTimestampsStmt select only
// rows whose stored timestamps are NOT in the current format, so the
// migration pass does not scan the (deliberately unbounded) runs table on
// every open.
var (
	unmigratedRunTimestampsStmt = `SELECT id, deadline, updated_at FROM runs
	WHERE deadline NOT LIKE '` + currentTimestampLike + `'
	   OR updated_at NOT LIKE '` + currentTimestampLike + `'`

	unmigratedActorTimestampsStmt = `SELECT actor_name, last_active FROM actor_activity
	WHERE last_active NOT LIKE '` + currentTimestampLike + `'`
)

// migrateTimestampFormat rewrites timestamps stored in the legacy RFC3339Nano
// timeStr format (its trailing-zero trimming broke lexicographic TEXT ordering
// over deadline/updated_at/last_active) into the current fixed-width format.
// The query filters to rows not already in the current format, so an
// up-to-date database is not scanned at open. Already-current rows re-format
// to themselves, so the pass is idempotent; both backends call it at open.
func migrateTimestampFormat(ctx context.Context, db *sql.DB, ph func(i int) string) error {
	// Rows are read fully before any UPDATE so the single-connection SQLite
	// pool cannot deadlock on an open cursor.

	rows, err := db.QueryContext(ctx, unmigratedRunTimestampsStmt)
	if err != nil {
		return fmt.Errorf("journal: migrate timestamp format: %w", err)
	}
	type runStamps struct{ id, deadline, updatedAt string }
	var runRows []runStamps
	for rows.Next() {
		var s runStamps
		if err := rows.Scan(&s.id, &s.deadline, &s.updatedAt); err != nil {
			_ = rows.Close()
			return fmt.Errorf("journal: migrate timestamp format: %w", err)
		}
		runRows = append(runRows, s)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("journal: migrate timestamp format: %w", err)
	}
	_ = rows.Close()

	for _, s := range runRows {
		deadline, err := reformatTimestamp(s.deadline)
		if err != nil {
			return fmt.Errorf("journal: migrate timestamp format (run %s deadline): %w", s.id, err)
		}
		updatedAt, err := reformatTimestamp(s.updatedAt)
		if err != nil {
			return fmt.Errorf("journal: migrate timestamp format (run %s updated_at): %w", s.id, err)
		}
		if deadline == s.deadline && updatedAt == s.updatedAt {
			continue // already in the current format
		}
		if _, err := db.ExecContext(ctx,
			`UPDATE runs SET deadline=`+ph(0)+`, updated_at=`+ph(1)+` WHERE id=`+ph(2),
			deadline, updatedAt, s.id); err != nil {
			return fmt.Errorf("journal: migrate timestamp format (run %s): %w", s.id, err)
		}
	}

	rows, err = db.QueryContext(ctx, unmigratedActorTimestampsStmt)
	if err != nil {
		return fmt.Errorf("journal: migrate timestamp format: %w", err)
	}
	type actorStamp struct{ actor, lastActive string }
	var actorRows []actorStamp
	for rows.Next() {
		var a actorStamp
		if err := rows.Scan(&a.actor, &a.lastActive); err != nil {
			_ = rows.Close()
			return fmt.Errorf("journal: migrate timestamp format: %w", err)
		}
		actorRows = append(actorRows, a)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("journal: migrate timestamp format: %w", err)
	}
	_ = rows.Close()

	for _, a := range actorRows {
		lastActive, err := reformatTimestamp(a.lastActive)
		if err != nil {
			return fmt.Errorf("journal: migrate timestamp format (actor %s): %w", a.actor, err)
		}
		if lastActive == a.lastActive {
			continue // already in the current format
		}
		if _, err := db.ExecContext(ctx,
			`UPDATE actor_activity SET last_active=`+ph(0)+` WHERE actor_name=`+ph(1),
			lastActive, a.actor); err != nil {
			return fmt.Errorf("journal: migrate timestamp format (actor %s): %w", a.actor, err)
		}
	}
	return nil
}

// reformatTimestamp parses a stored timestamp in either the legacy
// RFC3339Nano format or the current fixed-width format and renders it in the
// current one. An empty value passes through unchanged.
func reformatTimestamp(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return "", err
	}
	return timeStr(t), nil
}

// Store is the persistence interface for the run journal.
type Store interface {
	CreateRun(ctx context.Context, r Run) error
	UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error // read-modify-write in one tx
	Run(ctx context.Context, id string) (Run, error)                       // sql.ErrNoRows if absent
	RunsByStatus(ctx context.Context, statuses ...RunStatus) ([]Run, error)
	// LatestRunByActor returns the most recently updated run for an actor name.
	// ok is false when no run references that actor.
	LatestRunByActor(ctx context.Context, actorName string) (r Run, ok bool, err error)
	TouchActor(ctx context.Context, actorName string, at time.Time) error
	// StaleActors returns the actor names whose recorded activity is strictly older than before, in deterministic order.
	StaleActors(ctx context.Context, before time.Time) ([]string, error)
	// DeleteActorActivity removes the activity row for an actor (the TTL reaper
	// deletes it alongside the actor itself).
	DeleteActorActivity(ctx context.Context, actorName string) error
	// Ping verifies the backing database is reachable (readiness probe).
	Ping(ctx context.Context) error
	// Close releases the store's resources. Like a normal sql.DB, Close must not
	// run concurrently with any other Store call: callers close it only after
	// all goroutines that use the store have stopped.
	Close() error
}

// secretKeyRe matches a JSON object key that holds credential material. Keys
// are matched case-insensitively as an unanchored substring search, exactly per
// the Global-Constraint regex `(?i)token|secret|credential|password|api[-_]?key`.
// As a result, any key containing one of these substrings (e.g. "github_token",
// "api_key", "client_secret") is stripped. This is intentionally conservative:
// it may drop near-misses like "tokenizer", which is acceptable for payload
// persistence safety.
var secretKeyRe = regexp.MustCompile(`(?i)token|secret|credential|password|api[-_]?key`)

// SanitizePayload recursively drops any object key matching secretKeyRe before
// the payload can be persisted. Value/array elements are preserved; only
// secret keys (and their values) are removed. On input that is not valid JSON,
// SanitizePayload returns the empty object `{}` (dropping all content) so a
// malformed secret-bearing payload can never round-trip a credential verbatim.
func SanitizePayload(raw json.RawMessage) json.RawMessage {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // preserve numeric fidelity where possible
	if err := dec.Decode(&v); err != nil {
		return json.RawMessage(`{}`)
	}
	cleaned := sanitizeValue(v)
	out, err := json.Marshal(cleaned)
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
			if secretKeyRe.MatchString(k) {
				continue
			}
			out[k] = sanitizeValue(val)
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

// Fingerprint returns a sha256 hex digest over a canonical, unambiguous
// encoding of the profile name, the canonical JSON of the profile, the repo and
// the branch. Any change to any input changes the digest. Length-prefixed
// framing prevents ambiguity where one field's content could otherwise bleed
// into the next.
func Fingerprint(profile string, p config.Profile, repo, branch string) string {
	profileJSON, err := json.Marshal(p)
	if err != nil {
		profileJSON = []byte("{}")
	}
	h := sha256.New()
	writeField := func(s []byte) {
		var l [8]byte
		binary.BigEndian.PutUint64(l[:], uint64(len(s)))
		h.Write(l[:])
		h.Write(s)
	}
	writeField([]byte(profile))
	writeField(profileJSON)
	writeField([]byte(repo))
	writeField([]byte(branch))
	return hex.EncodeToString(h.Sum(nil))
}
