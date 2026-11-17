package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	// Driver registration only: registers the pgx database/sql driver the
	// Postgres DSN in NewPostgres uses.
	_ "github.com/jackc/pgx/v5/stdlib"
)

// PostgresStore implements Store on top of a PostgreSQL database. It holds a
// session-level advisory lock keyed by a config-provided instance ID for its
// lifetime so that two processes configured with the same bridge identity
// cannot share the journal. Row-level SELECT ... FOR UPDATE inside UpdateRun's
// transaction provides the read-modify-write isolation that SQLite gets from
// BEGIN IMMEDIATE.
//
// The advisory lock is session-scoped: a PostgreSQL restart or failover ends
// the lock session while pooled queries reconnect transparently. Every write
// therefore revalidates the lock on the lock connection first (see
// revalidateAdvisoryLock), so a lock-less replica fails fast instead of
// serving alongside the replica that re-acquired the lock.
type PostgresStore struct {
	db       *sql.DB
	lockConn *sql.Conn
	// lockMu serializes access to lockConn: a *sql.Conn must not be used by
	// two goroutines at once, and revalidation runs on every write.
	lockMu  sync.Mutex
	lockKey int64
}

var _ Store = (*PostgresStore)(nil)

// defaultPostgresInstanceID is used when NewPostgres is given an empty
// instanceID, matching the binary's single-instance default identity.
const defaultPostgresInstanceID = "multica-substrate"

// postgresSchema mirrors the SQLite schema, with BYTEA for the payload. Both
// schemas and all statements are derived from the shared runColumnDefs, so
// they cannot drift. Scans decode the same TEXT columns, so scanRun is shared
// between both backends.
var postgresSchema = `
CREATE TABLE IF NOT EXISTS runs (
  ` + columnDefs(func(d runColumnDef) string { return d.postgresType }) + `);
CREATE INDEX IF NOT EXISTS runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS runs_actor ON runs(actor_name);
CREATE TABLE IF NOT EXISTS actor_activity (
  actor_name TEXT PRIMARY KEY, last_active TEXT NOT NULL);
`

// postgresMigrations adds columns introduced after the initial schema. They are
// additive and idempotent: ADD COLUMN IF NOT EXISTS is a no-op when the column
// already exists, including on a fresh database created by postgresSchema.
var postgresMigrations = []string{
	`ALTER TABLE runs ADD COLUMN IF NOT EXISTS provider_session_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE runs ADD COLUMN IF NOT EXISTS bootstrap_done INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE runs ADD COLUMN IF NOT EXISTS final_text TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE runs ADD COLUMN IF NOT EXISTS crash_retries INTEGER NOT NULL DEFAULT 0`,
}

// Statements are derived from the shared runColumnDefs so the column lists
// cannot drift between backends.
var (
	pgInsertRunStmt = fmt.Sprintf(`
INSERT INTO runs (%s)
VALUES (%s)`, runColumnList(), numberedPlaceholders(len(runColumns)))

	pgUpdateRunStmt = fmt.Sprintf(`
UPDATE runs SET %s WHERE id=$%d`, setAssignments(dollarPh), len(runColumns))

	pgSelectRunStmt = fmt.Sprintf(`
SELECT %s
  FROM runs WHERE id=$1`, runColumnList())
)

var pgSelectRunForUpdateStmt = pgSelectRunStmt + ` FOR UPDATE`

var pgLatestRunByActorStmt = fmt.Sprintf(`
SELECT %s
  FROM runs WHERE actor_name = $1 ORDER BY updated_at DESC, id DESC LIMIT 1`, runColumnList())

// NewPostgres opens the journal at dsn and takes a session-level
// pg_try_advisory_lock keyed by instanceID. The caller derives instanceID from
// the configured bridge identity (e.g. workspace + bridge name): two processes
// with the same ID cannot share the journal; distinct replicas must use
// distinct IDs. An empty instanceID defaults to "multica-substrate".
//
// The DSN is never included in returned errors.
func NewPostgres(ctx context.Context, dsn, instanceID string) (*PostgresStore, error) {
	if instanceID == "" {
		instanceID = defaultPostgresInstanceID
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("journal: open database: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: ping database: %w", err)
	}

	if _, err := db.ExecContext(ctx, postgresSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: apply schema: %w", err)
	}
	for _, stmt := range postgresMigrations {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("journal: apply migration: %w", err)
		}
	}
	if err := migrateTimestampFormat(ctx, db, dollarPh); err != nil {
		_ = db.Close()
		return nil, err
	}

	// A dedicated connection holds the session-level advisory lock, so the lock
	// is not affected by pool churn and is released only by Close or by the
	// connection dying.
	lockConn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: acquire lock connection: %w", err)
	}

	lockKey := advisoryKey(instanceID)
	var acquired bool
	if err := lockConn.QueryRowContext(ctx,
		`SELECT pg_try_advisory_lock($1)`, lockKey).Scan(&acquired); err != nil {
		_ = lockConn.Close()
		_ = db.Close()
		return nil, fmt.Errorf("journal: acquire advisory lock: %w", err)
	}
	if !acquired {
		_ = lockConn.Close()
		_ = db.Close()
		return nil, errors.New("journal: journal is locked by another instance")
	}

	return &PostgresStore{db: db, lockConn: lockConn, lockKey: lockKey}, nil
}

// advisoryNamespace domain-separates journal locks from advisory locks taken by
// unrelated applications in the same database, so a hash collision across
// namespaces cannot block or be blocked by them.
const advisoryNamespace = "multica-substrate-journal:"

// advisoryKey derives the 64-bit advisory-lock key from an instance ID.
func advisoryKey(instanceID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(advisoryNamespace + instanceID))
	return int64(h.Sum64())
}

// errLostJournalLock reports that this store no longer holds the journal's
// advisory lock (e.g. after a Postgres restart or failover another replica
// may hold it), so writes must fail fast. Grep for it to find every guarded
// write path.
var errLostJournalLock = errors.New("journal: lost journal advisory lock")

// revalidateAdvisoryLock re-arms the session-level advisory lock on the lock
// connection immediately before a write. If the session still holds the lock,
// pg_try_advisory_lock succeeds instantly (the stacked level stays held until
// the session ends, which is harmless); if another replica holds it, it
// returns false; if the lock connection itself died (the failover case), the
// query errors. All three outcomes except "still held" surface as
// errLostJournalLock.
func (s *PostgresStore) revalidateAdvisoryLock(ctx context.Context) error {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.lockConn == nil {
		return errLostJournalLock
	}
	var acquired bool
	if err := s.lockConn.QueryRowContext(ctx,
		`SELECT pg_try_advisory_lock($1)`, s.lockKey).Scan(&acquired); err != nil {
		return fmt.Errorf("%w: lock connection unavailable: %w", errLostJournalLock, err)
	}
	if !acquired {
		return errLostJournalLock
	}
	return nil
}

// Ping verifies the database is reachable. A closed store is not ready.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return pingStore(ctx, s.db)
}

// Close releases the advisory lock (best-effort) and closes the lock connection
// and the pool. The lock is session-scoped, so a server restart/failover that
// ends the lock session releases it before Close runs; Close then simply has
// nothing left to unlock.
func (s *PostgresStore) Close() error {
	var first error
	if s.lockConn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		// Best-effort: a failed unlock still releases when the session ends.
		_, _ = s.lockConn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, s.lockKey)
		cancel()
		if err := s.lockConn.Close(); err != nil && first == nil {
			first = err
		}
		s.lockConn = nil
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil && first == nil {
			first = err
		}
		s.db = nil
	}
	return first
}

// CreateRun writes a single run. The payload is sanitized here so no caller
// can persist credential-bearing JSON, and updated_at defaults to the current
// UTC time when zero. A duplicate id returns an error.
func (s *PostgresStore) CreateRun(ctx context.Context, r Run) error {
	r.Payload = SanitizePayload(r.Payload)
	pending, err := prepareRun(&r)
	if err != nil {
		return err
	}

	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, pgInsertRunStmt, runArgs(&r, pending)...); err != nil {
		return fmt.Errorf("journal: create run: %w", err)
	}
	return nil
}

// UpdateRun performs a read-modify-write in a single transaction: SELECT the run
// WITH FOR UPDATE, decode it, invoke fn on the decoded value, re-encode and
// UPDATE, then COMMIT. If fn returns an error the transaction is rolled back and
// fn's error is returned verbatim (no partial write).
//
// The isolation level is requested explicitly as READ COMMITTED rather than
// inherited from default_transaction_isolation, so the documented post-lock
// re-read always observes the latest committed row after FOR UPDATE waits.
func (s *PostgresStore) UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("journal: begin update: %w", err)
	}
	// Rollback after a successful Commit returns sql.ErrTxDone, which is
	// intentionally ignored.
	defer func() { _ = tx.Rollback() }()

	// Revalidate inside the write transaction so a lock-less replica's writes
	// fail fast before any row is touched; the deferred ROLLBACK undoes
	// nothing but keeps the error path uniform with updateRunInTx.
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	if err := updateRunInTx(ctx, tx, pgSelectRunForUpdateStmt, pgUpdateRunStmt, id, fn); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("journal: commit update: %w", err)
	}
	return nil
}

// Run fetches a single run by id, returning sql.ErrNoRows if absent.
func (s *PostgresStore) Run(ctx context.Context, id string) (Run, error) {
	row := s.db.QueryRowContext(ctx, pgSelectRunStmt, id)
	return scanRun(row)
}

// LatestRunByActor implements Store.LatestRunByActor.
func (s *PostgresStore) LatestRunByActor(ctx context.Context, actorName string) (Run, bool, error) {
	return latestRunByActor(ctx, s.db, pgLatestRunByActorStmt, actorName)
}

// RunsByStatus returns runs matching any of the given statuses, ordered
// deterministically by updated_at then id.
func (s *PostgresStore) RunsByStatus(ctx context.Context, statuses ...RunStatus) ([]Run, error) {
	return runsByStatus(ctx, s.db, statuses, dollarPh)
}

// ActorLastActive returns the last activity time for an actor, or the zero time
// (and nil error) when the actor has no recorded activity.
func (s *PostgresStore) ActorLastActive(ctx context.Context, actorName string) (time.Time, error) {
	return actorLastActive(ctx, s.db, actorName, dollarPh)
}

// TouchActor upserts the last-activity timestamp for an actor, atomically.
// The write revalidates the journal advisory lock first, like every write
// (see the type comment): a lock-less replica must fail fast.
func (s *PostgresStore) TouchActor(ctx context.Context, actorName string, at time.Time) error {
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	return touchActor(ctx, s.db, actorName, at, dollarPh)
}

// StaleActors implements Store.StaleActors.
func (s *PostgresStore) StaleActors(ctx context.Context, before time.Time) ([]string, error) {
	return staleActors(ctx, s.db, before, dollarPh)
}

// DeleteActorActivity removes an actor's activity row. It is a no-op when the
// row is absent. The write revalidates the journal advisory lock first, like
// every write (see the type comment): a lock-less replica must fail fast.
func (s *PostgresStore) DeleteActorActivity(ctx context.Context, actorName string) error {
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	return deleteActorActivity(ctx, s.db, actorName, dollarPh)
}
