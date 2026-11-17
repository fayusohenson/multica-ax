package journal

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	// Driver registration only: registers the modernc.org/sqlite driver
	// under the name the DSN in NewSQLite uses.
	_ "modernc.org/sqlite"
)

// schema is derived from the shared runColumnDefs so the column list cannot
// drift from the statements.
var schema = `
CREATE TABLE IF NOT EXISTS runs (
  ` + columnDefs(func(d runColumnDef) string { return d.sqliteType }) + `);
CREATE INDEX IF NOT EXISTS runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS runs_actor ON runs(actor_name);
CREATE TABLE IF NOT EXISTS actor_activity (
  actor_name TEXT PRIMARY KEY, last_active TEXT NOT NULL);
`

// Additive migrations; on a fresh DB each ALTER fails with duplicate-column (the schema already includes it), which is ignored.
var migrations = []string{
	`ALTER TABLE runs ADD COLUMN provider_session_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE runs ADD COLUMN bootstrap_done INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE runs ADD COLUMN final_text TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE runs ADD COLUMN crash_retries INTEGER NOT NULL DEFAULT 0`,
}

// SQLiteStore implements Store on top of a modernc.org/sqlite database file.
// It holds an exclusive advisory lock on <path>.lock for its lifetime so that
// a second process opening the same journal fails immediately.
type SQLiteStore struct {
	db   *sql.DB
	lock *os.File
}

// NewSQLite creates the journal at path with restrictive permissions (dir 0700, db 0600) and an exclusive flock on <path>.lock; a second process fails with a "locked by another process" error.
func NewSQLite(path string) (*SQLiteStore, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("journal: create directory: %w", err)
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, fmt.Errorf("journal: chmod directory: %w", err)
	}

	lockPath := path + ".lock"
	lock, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, fmt.Errorf("journal: open lock file: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		// Name the holder so the operator can find and kill it without a
		// node debug pod. The flock itself is released by the kernel the
		// moment the holder dies, so a lingering lock means a live (usually
		// wedged) process. The recorded PID is advisory: it names the last
		// acquirer, which is the holder unless it died without cleanup.
		if holder := readLockHolder(lockPath); holder != "" {
			err = fmt.Errorf("%w (holder %s)", err, holder)
		}
		_ = lock.Close()
		return nil, fmt.Errorf("journal: journal directory is locked by another process: %w", err)
	}
	if err := writeLockHolder(lock, os.Getpid()); err != nil {
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		return nil, fmt.Errorf("journal: record lock holder: %w", err)
	}

	// DSN uses the database/sql file semantics (no cgo). The path is escaped
	// per the SQLite URI rules (? delimits the query, # the fragment, % starts
	// a hex escape, space is encoded) so a journal file named e.g. "a?b.db"
	// opens literally instead of being truncated at the '?'. '%' must be
	// escaped first.
	dsn := "file:" + uriEscape(path) + "?_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		return nil, fmt.Errorf("journal: open database: %w", err)
	}

	// SQLite is a single-writer store: restrict the pool to one connection so
	// that in-process writers never contend with each other on BEGIN IMMEDIATE
	// (flock only guards against a second Store instance/process). Idle limit is
	// set to match to keep that lone connection warm instead of cycling it.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		return nil, fmt.Errorf("journal: apply schema: %w", err)
	}
	for _, stmt := range migrations {
		if _, err := db.Exec(stmt); err != nil && !isDuplicateColumn(err) {
			_ = db.Close()
			_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
			_ = lock.Close()
			return nil, fmt.Errorf("journal: apply migration: %w", err)
		}
	}
	if err := migrateTimestampFormat(context.Background(), db, questionPh); err != nil {
		_ = db.Close()
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		return nil, err
	}

	if err := os.Chmod(path, 0600); err != nil {
		_ = db.Close()
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		return nil, fmt.Errorf("journal: chmod database: %w", err)
	}

	return &SQLiteStore{db: db, lock: lock}, nil
}

// Close releases the flock and closes the underlying database.
func (s *SQLiteStore) Close() error {
	var first error
	if s.lock != nil {
		if err := syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN); err != nil && first == nil {
			first = err
		}
		if err := s.lock.Close(); err != nil && first == nil {
			first = err
		}
		s.lock = nil
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil && first == nil {
			first = err
		}
		s.db = nil
	}
	return first
}

// lockHolderLine is the single advisory line written to <path>.lock on
// acquisition: "pid <pid>". A truncated or foreign line is reported as-is
// rather than guessed at.
const lockHolderLine = "pid %d\n"

// writeLockHolder stamps the acquiring process into the lock file. The stamp
// is advisory (the flock, not the file, is the lock); it exists so a
// contending process can name the holder in its error.
func writeLockHolder(lock *os.File, pid int) error {
	if err := lock.Truncate(0); err != nil {
		return err
	}
	if _, err := lock.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err := fmt.Fprintf(lock, lockHolderLine, pid)
	if err != nil {
		return err
	}
	return lock.Sync()
}

// readLockHolder reads the holder stamp, "" when absent or unreadable.
func readLockHolder(lockPath string) string {
	data, err := os.ReadFile(lockPath)
	if err != nil {
		return ""
	}
	line := strings.TrimSpace(string(data))
	return line
}

// Ping verifies the database is reachable. A closed store is not ready.
func (s *SQLiteStore) Ping(ctx context.Context) error {
	return pingStore(ctx, s.db)
}

// timeFormat renders a constant 9-digit fractional second: time.RFC3339Nano
// trims trailing zeros, so the lexicographic order of the stored TEXT diverged
// from chronological order (".1Z" sorts after ".12Z" but is earlier), breaking
// every ORDER BY over these columns. Both backends store deadline, updated_at
// and last_active as TEXT in this format.
const timeFormat = "2006-01-02T15:04:05.000000000Z07:00"

func timeStr(t time.Time) string { return t.UTC().Format(timeFormat) }

// uriEscape percent-encodes characters that would otherwise change how the
// SQLite URI filename is parsed (% must come first so it is not double-escaped).
func uriEscape(path string) string {
	return strings.NewReplacer(
		"%", "%25",
		"?", "%3f",
		"#", "%23",
		" ", "%20",
	).Replace(path)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Statements are derived from the shared runColumnDefs so the column lists
// cannot drift between backends.
var (
	insertRunStmt = fmt.Sprintf(`
INSERT INTO runs (%s)
VALUES (%s)`, runColumnList(), questionPlaceholders(len(runColumns)))

	updateRunStmt = fmt.Sprintf(`
UPDATE runs SET %s WHERE id=?`, setAssignments(questionPh))

	selectRunStmt = fmt.Sprintf(`
SELECT %s
  FROM runs WHERE id=?`, runColumnList())

	latestRunByActorStmt = fmt.Sprintf(`
SELECT %s
  FROM runs WHERE actor_name = ? ORDER BY updated_at DESC, id DESC LIMIT 1`, runColumnList())
)

// runInImmediateTx acquires the pool's single connection, opens a BEGIN
// IMMEDIATE transaction, runs fn, and COMMITs. If fn returns an error, or the
// COMMIT fails, the transaction is rolled back by the deferred ROLLBACK (the
// rollback is issued on a background context so it still runs when ctx is
// done). The acquire and commit error strings are parameterized by op so each
// caller keeps its original wording ("create" / "update").
func runInImmediateTx(ctx context.Context, db *sql.DB, op string, fn func(conn *sql.Conn) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("journal: acquire conn for %s: %w", op, err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("journal: begin immediate: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	if err := fn(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return fmt.Errorf("journal: commit %s: %w", op, err)
	}
	committed = true
	return nil
}

// CreateRun writes a single run in one transaction. The payload is sanitized
// here so no caller can persist credential-bearing JSON, and updated_at is
// set to the current UTC time.
func (s *SQLiteStore) CreateRun(ctx context.Context, r Run) error {
	r.Payload = SanitizePayload(r.Payload)
	pending, err := prepareRun(&r)
	if err != nil {
		return err
	}

	return runInImmediateTx(ctx, s.db, "create", func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, insertRunStmt, runArgs(&r, pending)...); err != nil {
			return fmt.Errorf("journal: create run: %w", err)
		}
		return nil
	})
}

// UpdateRun performs a read-modify-write in a single BEGIN IMMEDIATE
// transaction: SELECT the run, decode it, invoke fn on the decoded value,
// re-encode and UPDATE, then COMMIT. If fn returns an error the transaction is
// rolled back and fn's error is returned verbatim (no partial write).
func (s *SQLiteStore) UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error {
	return runInImmediateTx(ctx, s.db, "update", func(conn *sql.Conn) error {
		return updateRunInTx(ctx, conn, selectRunStmt, updateRunStmt, id, fn)
	})
}

// Run fetches a single run by id, returning sql.ErrNoRows if absent.
func (s *SQLiteStore) Run(ctx context.Context, id string) (Run, error) {
	row := s.db.QueryRowContext(ctx, selectRunStmt, id)
	return scanRun(row)
}

// LatestRunByActor implements Store.LatestRunByActor.
func (s *SQLiteStore) LatestRunByActor(ctx context.Context, actorName string) (Run, bool, error) {
	return latestRunByActor(ctx, s.db, latestRunByActorStmt, actorName)
}

// RunsByStatus returns runs matching any of the given statuses, ordered
// deterministically by updated_at then id.
func (s *SQLiteStore) RunsByStatus(ctx context.Context, statuses ...RunStatus) ([]Run, error) {
	return runsByStatus(ctx, s.db, statuses, questionPh)
}

// ActorLastActive returns the last activity time for an actor, or the zero time
// (and nil error) when the actor has no recorded activity.
func (s *SQLiteStore) ActorLastActive(ctx context.Context, actorName string) (time.Time, error) {
	return actorLastActive(ctx, s.db, actorName, questionPh)
}

// TouchActor upserts the last-activity timestamp for an actor, atomically.
func (s *SQLiteStore) TouchActor(ctx context.Context, actorName string, at time.Time) error {
	return touchActor(ctx, s.db, actorName, at, questionPh)
}

// StaleActors implements Store.StaleActors.
func (s *SQLiteStore) StaleActors(ctx context.Context, before time.Time) ([]string, error) {
	return staleActors(ctx, s.db, before, questionPh)
}

// DeleteActorActivity removes an actor's activity row. It is a no-op when the
// row is absent.
func (s *SQLiteStore) DeleteActorActivity(ctx context.Context, actorName string) error {
	return deleteActorActivity(ctx, s.db, actorName, questionPh)
}

// scanRun decodes a single row into a Run. scanner is either *sql.Row or *sql.Rows.
func scanRun(scanner interface{ Scan(dest ...any) error }) (Run, error) {
	var r Run
	var kind, status string
	var pendingRaw string
	var payload []byte
	var bootstrapDone int
	var deadlineRaw, updatedRaw string
	err := scanner.Scan(&r.ID, &r.TaskID, &kind, &r.WorkspaceID, &r.AgentID,
		&r.Profile, &r.Fingerprint, &r.ActorName, &r.ProviderSessionID,
		&bootstrapDone, &r.IssueRevision, &status, &r.EventCursor, &r.FinalText,
		&r.CrashRetries, &pendingRaw, &payload, &deadlineRaw, &updatedRaw)
	if err != nil {
		return Run{}, err
	}
	r.Kind = RunKind(kind)
	r.Status = RunStatus(status)
	r.BootstrapDone = bootstrapDone != 0
	r.Payload = json.RawMessage(payload)

	if pendingRaw != "" {
		var ps PendingSubmit
		if err := json.Unmarshal([]byte(pendingRaw), &ps); err != nil {
			return Run{}, fmt.Errorf("journal: decode pending_submit: %w", err)
		}
		r.PendingSubmit = &ps
	}

	if deadlineRaw != "" {
		t, err := time.Parse(time.RFC3339Nano, deadlineRaw)
		if err != nil {
			return Run{}, fmt.Errorf("journal: parse deadline: %w", err)
		}
		r.Deadline = t.UTC()
	}
	if updatedRaw != "" {
		t, err := time.Parse(time.RFC3339Nano, updatedRaw)
		if err != nil {
			return Run{}, fmt.Errorf("journal: parse updated_at: %w", err)
		}
		r.UpdatedAt = t.UTC()
	}
	return r, nil
}

func marshalPending(p *PendingSubmit) (string, error) {
	if p == nil {
		return "", nil
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// isDuplicateColumn reports whether err is SQLite's "duplicate column name"
// error, which is how the additive provider_session_id migration reports that
// the column is already present.
func isDuplicateColumn(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "duplicate column name")
}
