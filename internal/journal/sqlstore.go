package journal

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// runColumns are the columns every run statement reads and writes, in
// runArgs and scanRun order: the keys the store queries by, then the rest of
// the Run as one JSON document.
const runColumns = "id, actor_name, status, fingerprint, updated_at, doc"

// dialect is everything that differs between the SQL backends' queries.
type dialect struct {
	ph func(i int) string // the i-th (0-based) bind parameter
	// updateTx runs fn in the transaction UpdateRun reads and writes in;
	// lockRow is appended to that read.
	updateTx func(ctx context.Context, db *sql.DB, fn func(runExecutor) error) error
	lockRow  string

	insert, update, selectByID, selectForUpdate, latestReadyByActor string
}

const schema = `
CREATE TABLE IF NOT EXISTS runs (
  id TEXT PRIMARY KEY,
  actor_name TEXT NOT NULL,
  status TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  doc TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS runs_actor ON runs(actor_name);
CREATE TABLE IF NOT EXISTS actor_activity (
  actor_name TEXT PRIMARY KEY, last_active TEXT NOT NULL);
`

// newDialect renders d's run statements.
func newDialect(d dialect) *dialect {
	ph := d.ph
	d.insert = "INSERT INTO runs (" + runColumns + ") VALUES (" + d.placeholders(6) + ")"
	// id is the WHERE key of the update and is bound last.
	d.update = fmt.Sprintf("UPDATE runs SET actor_name=%s, status=%s, fingerprint=%s, updated_at=%s, doc=%s WHERE id=%s",
		ph(0), ph(1), ph(2), ph(3), ph(4), ph(5))
	d.selectByID = "SELECT " + runColumns + " FROM runs WHERE id=" + ph(0)
	d.selectForUpdate = d.selectByID + d.lockRow
	d.latestReadyByActor = "SELECT " + runColumns + " FROM runs WHERE actor_name=" + ph(0) + " AND fingerprint<>'' ORDER BY updated_at DESC, id DESC LIMIT 1"
	return &d
}

func (d *dialect) placeholders(n int) string {
	ph := make([]string, n)
	for i := range ph {
		ph[i] = d.ph(i)
	}
	return strings.Join(ph, ", ")
}

// storeLock is a backend's single-writer lock, held for the store's lifetime.
type storeLock interface {
	// check fails when the lock is no longer held; every write runs it first.
	check(ctx context.Context) error
	release() error
}

// SQLStore implements Store on SQLite (NewSQLite) or PostgreSQL (NewPostgres).
type SQLStore struct {
	db   *sql.DB
	d    *dialect
	lock storeLock
}

var _ Store = (*SQLStore)(nil)

// migrate applies the schema after checking the stored schema version, 0
// for a fresh database. There is no migration: a journal written by another
// schema is refused.
func migrate(ctx context.Context, db *sql.DB, readVersion func() (int, error), writeVersion func() error) error {
	v, err := readVersion()
	if err != nil {
		return err
	}
	if v != 0 && v != schemaVersion {
		return fmt.Errorf("journal: schema version %d does not match this build's %d; start with a fresh journal or run a matching multica-ax", v, schemaVersion)
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("journal: apply schema: %w", err)
	}
	return writeVersion()
}

// schemaVersion is the journal schema this build writes.
const schemaVersion = 2

// Close implements Store.
func (s *SQLStore) Close() error {
	var first error
	// The db closes before the lock releases so a successor never overlaps it.
	if s.db != nil {
		first = s.db.Close()
		s.db = nil
	}
	if s.lock != nil {
		if err := s.lock.release(); err != nil && first == nil {
			first = err
		}
		s.lock = nil
	}
	return first
}

// Ping implements Store. A nil db is a closed store.
func (s *SQLStore) Ping(ctx context.Context) error {
	if s.db == nil {
		return errors.New("journal: ping: store is closed")
	}
	return s.db.PingContext(ctx)
}

// CreateRun implements Store.
func (s *SQLStore) CreateRun(ctx context.Context, r Run) error {
	if r.UpdatedAt.IsZero() {
		r.UpdatedAt = time.Now()
	}
	args, err := runArgs(&r)
	if err != nil {
		return err
	}
	if err := s.lock.check(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, s.d.insert, args...); err != nil {
		return fmt.Errorf("journal: create run: %w", err)
	}
	return nil
}

// runExecutor is satisfied by *sql.Conn and *sql.Tx.
type runExecutor interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// UpdateRun implements Store. sql.ErrNoRows and fn's error are returned
// unwrapped.
func (s *SQLStore) UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error {
	if err := s.lock.check(ctx); err != nil {
		return err
	}
	return s.d.updateTx(ctx, s.db, func(ex runExecutor) error {
		r, err := scanRun(ex.QueryRowContext(ctx, s.d.selectForUpdate, id))
		if err != nil {
			return err
		}
		if err := fn(&r); err != nil {
			return err
		}
		r.UpdatedAt = time.Now().UTC()
		args, err := runArgs(&r)
		if err != nil {
			return err
		}
		// Bind the original id for the WHERE clause, even if fn changed r.ID.
		args = append(args[1:], id)
		if _, err := ex.ExecContext(ctx, s.d.update, args...); err != nil {
			return fmt.Errorf("journal: update run: %w", err)
		}
		return nil
	})
}

// Run implements Store.
func (s *SQLStore) Run(ctx context.Context, id string) (Run, error) {
	return scanRun(s.db.QueryRowContext(ctx, s.d.selectByID, id))
}

// LatestReadyRunByActor implements Store.
func (s *SQLStore) LatestReadyRunByActor(ctx context.Context, actorName string) (Run, bool, error) {
	r, err := scanRun(s.db.QueryRowContext(ctx, s.d.latestReadyByActor, actorName))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, fmt.Errorf("journal: latest run by actor: %w", err)
	}
	return r, true, nil
}

// RunsByStatus implements Store.
func (s *SQLStore) RunsByStatus(ctx context.Context, statuses ...RunStatus) ([]Run, error) {
	if len(statuses) == 0 {
		return []Run{}, nil
	}
	args := make([]any, len(statuses))
	for i, st := range statuses {
		args[i] = string(st)
	}
	query := "SELECT " + runColumns + " FROM runs WHERE status IN (" + s.d.placeholders(len(statuses)) + ") ORDER BY updated_at, id"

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

// TouchActor implements Store. The ON CONFLICT clause is valid in both SQLite
// and PostgreSQL.
func (s *SQLStore) TouchActor(ctx context.Context, actorName string, at time.Time) error {
	if err := s.lock.check(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO actor_activity (actor_name, last_active) VALUES (`+s.d.placeholders(2)+`)
		ON CONFLICT(actor_name) DO UPDATE SET last_active=excluded.last_active`,
		actorName, timeStr(at))
	if err != nil {
		return fmt.Errorf("journal: touch actor: %w", err)
	}
	return nil
}

// StaleActors implements Store.
func (s *SQLStore) StaleActors(ctx context.Context, before time.Time) ([]string, error) {
	return s.actors(ctx, "stale actors", ` WHERE last_active < `+s.d.ph(0), timeStr(before))
}

// Actors implements Store.
func (s *SQLStore) Actors(ctx context.Context) ([]string, error) {
	return s.actors(ctx, "actors", "")
}

func (s *SQLStore) actors(ctx context.Context, op, where string, args ...any) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT actor_name FROM actor_activity`+where+` ORDER BY actor_name`, args...)
	if err != nil {
		return nil, fmt.Errorf("journal: %s: %w", op, err)
	}
	defer func() { _ = rows.Close() }()

	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("journal: scan %s: %w", op, err)
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("journal: iterate %s: %w", op, err)
	}
	return out, nil
}

// DeleteActorActivity implements Store.
func (s *SQLStore) DeleteActorActivity(ctx context.Context, actorName string) error {
	if err := s.lock.check(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM actor_activity WHERE actor_name = `+s.d.ph(0), actorName); err != nil {
		return fmt.Errorf("journal: delete actor activity: %w", err)
	}
	return nil
}

// PruneRuns implements Store. The kept run is the one LatestReadyRunByActor
// returns, so a resumable task keeps its session.
func (s *SQLStore) PruneRuns(ctx context.Context, before time.Time, terminal ...RunStatus) (int, error) {
	if err := s.lock.check(ctx); err != nil {
		return 0, err
	}
	if len(terminal) == 0 {
		return 0, nil
	}
	args := make([]any, 0, len(terminal)+1)
	for _, st := range terminal {
		args = append(args, string(st))
	}
	args = append(args, timeStr(before))
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM runs WHERE status IN (`+s.d.placeholders(len(terminal))+`) AND updated_at < `+s.d.ph(len(terminal))+`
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

// runArgs returns r's column values in runColumns order.
func runArgs(r *Run) ([]any, error) {
	doc, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("journal: encode run: %w", err)
	}
	return []any{r.ID, r.ActorName, string(r.Status), r.Fingerprint, timeStr(r.UpdatedAt), string(doc)}, nil
}

// scanRun decodes one runs row (from *sql.Row or *sql.Rows).
func scanRun(scanner interface{ Scan(dest ...any) error }) (Run, error) {
	var r Run
	var status, updatedAt, doc string
	if err := scanner.Scan(&r.ID, &r.ActorName, &status, &r.Fingerprint, &updatedAt, &doc); err != nil {
		return Run{}, err
	}
	if err := json.Unmarshal([]byte(doc), &r); err != nil {
		return Run{}, fmt.Errorf("journal: decode run %q: %w", r.ID, err)
	}
	t, err := parseTime(updatedAt)
	if err != nil {
		return Run{}, fmt.Errorf("journal: parse updated_at: %w", err)
	}
	r.Status, r.UpdatedAt, r.Deadline = RunStatus(status), t, r.Deadline.UTC()
	return r, nil
}

// timeFormat has fixed-width fractional seconds so stored TEXT sorts
// chronologically; RFC3339Nano trims trailing zeros (".1Z" > ".12Z").
const timeFormat = "2006-01-02T15:04:05.000000000Z07:00"

func timeStr(t time.Time) string { return t.UTC().Format(timeFormat) }

func parseTime(raw string) (time.Time, error) {
	t, err := time.Parse(timeFormat, raw)
	return t.UTC(), err
}
