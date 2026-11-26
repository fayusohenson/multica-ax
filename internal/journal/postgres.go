package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" driver
)

var (
	postgresSchema    = schemaDDL("BYTEA")
	pgStmts           = newRunStatements(dollarPh)
	pgSelectForUpdate = pgStmts.selectByID + " FOR UPDATE"
)

// PostgresStore implements Store on PostgreSQL. It holds a session-level
// advisory lock keyed by instance ID so two processes with the same identity
// cannot share the journal; UpdateRun gets its isolation from SELECT ... FOR
// UPDATE.
//
// A failover ends the lock session while pooled queries reconnect silently,
// so every write first revalidates the lock and fails fast if it is gone.
type PostgresStore struct {
	reader
	lockMu   sync.Mutex // a *sql.Conn must not be used concurrently
	lockConn *sql.Conn
	lockKey  int64
}

var _ Store = (*PostgresStore)(nil)

// defaultPostgresInstanceID is the instance ID used when none is given.
const defaultPostgresInstanceID = "multica-ax"

// advisoryNamespace separates journal lock keys from other applications'
// advisory locks in the same database.
const advisoryNamespace = "multica-ax-journal:"

// errLostJournalLock means this store no longer holds the journal's advisory
// lock (for example after a failover), so writes are refused.
var errLostJournalLock = errors.New("journal: lost journal advisory lock")

// NewPostgres opens the journal at dsn and takes a session-level advisory lock
// keyed by instanceID ("multica-ax" when empty). Distinct replicas must use
// distinct IDs. Returned errors never include the DSN.
func NewPostgres(ctx context.Context, dsn, instanceID string) (_ *PostgresStore, err error) {
	if instanceID == "" {
		instanceID = defaultPostgresInstanceID
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("journal: open database: %w", err)
	}
	defer func() {
		if err != nil {
			_ = db.Close()
		}
	}()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		return nil, fmt.Errorf("journal: ping database: %w", err)
	}
	if _, err := db.ExecContext(ctx, postgresSchema); err != nil {
		return nil, fmt.Errorf("journal: apply schema: %w", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);
		INSERT INTO schema_version SELECT `+strconv.Itoa(schemaVersion)+` WHERE NOT EXISTS (SELECT 1 FROM schema_version)`); err != nil {
		return nil, fmt.Errorf("journal: record schema version: %w", err)
	}
	var version int
	if err := db.QueryRowContext(ctx, `SELECT max(version) FROM schema_version`).Scan(&version); err != nil {
		return nil, fmt.Errorf("journal: read schema version: %w", err)
	}
	if err := checkSchemaVersion(version); err != nil {
		return nil, err
	}
	if err := addMissingRunColumns(ctx, db, "ALTER TABLE runs ADD COLUMN IF NOT EXISTS "); err != nil {
		return nil, err
	}

	// A dedicated connection holds the lock so pool churn cannot release it.
	lockConn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("journal: acquire lock connection: %w", err)
	}
	lockKey := advisoryKey(instanceID)
	var acquired bool
	if err := lockConn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, lockKey).Scan(&acquired); err != nil {
		_ = lockConn.Close()
		return nil, fmt.Errorf("journal: acquire advisory lock: %w", err)
	}
	if !acquired {
		_ = lockConn.Close()
		return nil, errors.New("journal: journal is locked by another instance")
	}
	return &PostgresStore{reader: reader{db: db, stmts: pgStmts, ph: dollarPh}, lockConn: lockConn, lockKey: lockKey}, nil
}

func advisoryKey(instanceID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(advisoryNamespace + instanceID))
	return int64(h.Sum64())
}

// revalidateAdvisoryLock re-takes the advisory lock on the lock connection.
// While the session holds it the call succeeds immediately (the extra
// stacked level is released with the session); if another session holds it,
// or the lock connection died, it returns errLostJournalLock.
func (s *PostgresStore) revalidateAdvisoryLock(ctx context.Context) error {
	s.lockMu.Lock()
	defer s.lockMu.Unlock()
	if s.lockConn == nil {
		return errLostJournalLock
	}
	// pgx closes a conn whose query is cancelled, which would drop the lock.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var acquired bool
	if err := s.lockConn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, s.lockKey).Scan(&acquired); err != nil {
		return fmt.Errorf("%w: lock connection unavailable: %w", errLostJournalLock, err)
	}
	if !acquired {
		return errLostJournalLock
	}
	return nil
}

// Close implements Store. Unlocking is best-effort: the lock is released with
// its session anyway.
func (s *PostgresStore) Close() error {
	var first error
	if s.lockConn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = s.lockConn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, s.lockKey)
		cancel()
		if err := s.lockConn.Close(); err != nil {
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

// CreateRun implements Store.
func (s *PostgresStore) CreateRun(ctx context.Context, r Run) error {
	enc, err := prepareRun(&r)
	if err != nil {
		return err
	}
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, pgStmts.insert, runArgs(&r, enc)...); err != nil {
		return fmt.Errorf("journal: create run: %w", err)
	}
	return nil
}

// UpdateRun implements Store. READ COMMITTED is requested explicitly so the
// row re-read after FOR UPDATE waits always sees the latest commit,
// regardless of default_transaction_isolation.
func (s *PostgresStore) UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("journal: begin update: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // ErrTxDone after Commit

	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	if err := updateRunInTx(ctx, tx, pgSelectForUpdate, pgStmts.update, id, fn); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("journal: commit update: %w", err)
	}
	return nil
}

// TouchActor implements Store.
func (s *PostgresStore) TouchActor(ctx context.Context, actorName string, at time.Time) error {
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	return touchActor(ctx, s.db, actorName, at, dollarPh)
}

// PruneRuns implements Store.
func (s *PostgresStore) PruneRuns(ctx context.Context, before time.Time, terminal ...RunStatus) (int, error) {
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return 0, err
	}
	return pruneRuns(ctx, s.db, dollarPh, before, terminal)
}

// DeleteActorActivity implements Store.
func (s *PostgresStore) DeleteActorActivity(ctx context.Context, actorName string) error {
	if err := s.revalidateAdvisoryLock(ctx); err != nil {
		return err
	}
	return deleteActorActivity(ctx, s.db, actorName, dollarPh)
}
