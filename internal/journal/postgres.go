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

var postgresDialect = newDialect(dialect{
	ph:       func(i int) string { return "$" + strconv.Itoa(i+1) },
	updateTx: readCommittedTx,
	// UpdateRun gets its isolation from SELECT ... FOR UPDATE.
	lockRow: " FOR UPDATE",
})

const defaultPostgresInstanceID = "multica-ax"

// advisoryNamespace separates journal lock keys from other applications'
// advisory locks in the same database.
const advisoryNamespace = "multica-ax-journal:"

// errLostJournalLock means this store no longer holds the journal's advisory
// lock (for example after a failover), so writes are refused.
var errLostJournalLock = errors.New("journal: lost journal advisory lock")

// NewPostgres opens the journal at dsn and takes a session-level advisory lock
// keyed by instanceID ("multica-ax" when empty) so two processes with the
// same identity cannot share the journal. Distinct replicas must use distinct
// IDs. Returned errors never include the DSN.
func NewPostgres(ctx context.Context, dsn, instanceID string) (*SQLStore, error) {
	return newPostgres(ctx, dsn, instanceID, LockWait)
}

func newPostgres(ctx context.Context, dsn, instanceID string, wait time.Duration) (_ *SQLStore, err error) {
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
	err = migrate(ctx, db, func() (int, error) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)`); err != nil {
			return 0, fmt.Errorf("journal: create schema version table: %w", err)
		}
		var version sql.NullInt64
		if err := db.QueryRowContext(ctx, `SELECT max(version) FROM schema_version`).Scan(&version); err != nil {
			return 0, fmt.Errorf("journal: read schema version: %w", err)
		}
		return int(version.Int64), nil
	}, func() error {
		if _, err := db.ExecContext(ctx, `INSERT INTO schema_version SELECT `+strconv.Itoa(schemaVersion)+` WHERE NOT EXISTS (SELECT 1 FROM schema_version)`); err != nil {
			return fmt.Errorf("journal: record schema version: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// A dedicated connection holds the lock so pool churn cannot release it.
	lockConn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("journal: acquire lock connection: %w", err)
	}
	lockKey := advisoryKey(instanceID)
	err = waitForLock(ctx, wait, time.Second, "journal: journal is locked by another instance",
		func() (bool, error) {
			var acquired bool
			if err := lockConn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, lockKey).Scan(&acquired); err != nil {
				return false, fmt.Errorf("journal: acquire advisory lock: %w", err)
			}
			return acquired, nil
		},
		func() string { return "" })
	if err != nil {
		_ = lockConn.Close()
		return nil, err
	}
	return &SQLStore{db: db, d: postgresDialect, lock: &advisoryLock{conn: lockConn, key: lockKey}}, nil
}

func advisoryKey(instanceID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(advisoryNamespace + instanceID))
	return int64(h.Sum64())
}

// advisoryLock is the session-level advisory lock NewPostgres holds on a
// dedicated connection. A failover ends the lock session while pooled queries
// reconnect silently, so every write first revalidates the lock and fails
// fast if it is gone.
type advisoryLock struct {
	mu   sync.Mutex // a *sql.Conn must not be used concurrently
	conn *sql.Conn
	key  int64
}

// check re-takes the advisory lock on the lock connection. While the session
// holds it the call succeeds immediately (the extra stacked level is released
// with the session); if another session holds it, or the lock connection
// died, it returns errLostJournalLock.
func (l *advisoryLock) check(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return errLostJournalLock
	}
	// pgx closes a conn whose query is cancelled, which would drop the lock.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var acquired bool
	if err := l.conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, l.key).Scan(&acquired); err != nil {
		return fmt.Errorf("%w: lock connection unavailable: %w", errLostJournalLock, err)
	}
	if !acquired {
		return errLostJournalLock
	}
	return nil
}

// release unlocks best-effort: the lock is released with its session anyway.
func (l *advisoryLock) release() error {
	if l.conn == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, _ = l.conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, l.key)
	cancel()
	err := l.conn.Close()
	l.conn = nil
	return err
}

// readCommittedTx runs fn in a transaction. READ COMMITTED is requested
// explicitly so the row re-read after FOR UPDATE waits always sees the latest
// commit, regardless of default_transaction_isolation.
func readCommittedTx(ctx context.Context, db *sql.DB, fn func(runExecutor) error) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("journal: begin update: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // ErrTxDone after Commit

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("journal: commit update: %w", err)
	}
	return nil
}
