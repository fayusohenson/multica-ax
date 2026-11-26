package journal

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

var (
	sqliteSchema = schemaDDL("BLOB")
	sqliteStmts  = newRunStatements(questionPh)
)

// SQLiteStore implements Store on a SQLite database file. It holds an
// exclusive flock on <path>.lock for its lifetime so a second process opening
// the same journal fails immediately.
type SQLiteStore struct {
	reader
	lock *os.File
}

var _ Store = (*SQLiteStore)(nil)

// NewSQLite opens or creates the journal at path (directory 0700, file 0600)
// and takes the exclusive lock.
func NewSQLite(path string) (_ *SQLiteStore, err error) {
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
		// The kernel drops the flock when its holder dies, so a held lock means
		// a live (often wedged) process; name it so the operator can find it.
		if holder := readLockHolder(lockPath); holder != "" {
			err = fmt.Errorf("%w (holder %s)", err, holder)
		}
		_ = lock.Close()
		return nil, fmt.Errorf("journal: journal directory is locked by another process: %w", err)
	}
	defer func() {
		if err != nil {
			releaseLock(lock)
		}
	}()
	if err := writeLockHolder(lock, os.Getpid()); err != nil {
		return nil, fmt.Errorf("journal: record lock holder: %w", err)
	}

	db, err := sql.Open("sqlite", "file:"+uriEscape(path)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, fmt.Errorf("journal: open database: %w", err)
	}
	defer func() {
		if err != nil {
			_ = db.Close()
		}
	}()
	// One connection: in-process writers then never contend on BEGIN
	// IMMEDIATE (the flock only guards against other processes).
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.Exec(sqliteSchema); err != nil {
		return nil, fmt.Errorf("journal: apply schema: %w", err)
	}
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return nil, fmt.Errorf("journal: read schema version: %w", err)
	}
	if err := checkSchemaVersion(version); err != nil {
		return nil, err
	}
	if err := addMissingRunColumns(context.Background(), db, "ALTER TABLE runs ADD COLUMN "); err != nil {
		return nil, err
	}
	if _, err := db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
		return nil, fmt.Errorf("journal: set schema version: %w", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		return nil, fmt.Errorf("journal: chmod database: %w", err)
	}
	return &SQLiteStore{reader: reader{db: db, stmts: sqliteStmts, ph: questionPh}, lock: lock}, nil
}

func releaseLock(lock *os.File) {
	_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	_ = lock.Close()
}

// Close implements Store.
func (s *SQLiteStore) Close() error {
	var first error
	if s.lock != nil {
		if err := syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN); err != nil {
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

// writeLockHolder records "pid <pid>" in the lock file. It is advisory only:
// the flock is the lock, the stamp just names the holder in errors.
func writeLockHolder(lock *os.File, pid int) error {
	if err := lock.Truncate(0); err != nil {
		return err
	}
	if _, err := lock.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(lock, "pid %d\n", pid); err != nil {
		return err
	}
	return lock.Sync()
}

// readLockHolder returns the lock file's holder stamp, or "".
func readLockHolder(lockPath string) string {
	data, err := os.ReadFile(lockPath)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

// uriEscape escapes the characters that change how a SQLite URI filename is
// parsed, so a path such as "a?b.db" opens literally. '%' must come first.
func uriEscape(path string) string {
	return strings.NewReplacer(
		"%", "%25",
		"?", "%3f",
		"#", "%23",
		" ", "%20",
	).Replace(path)
}

// runInImmediateTx runs fn on the pool's connection inside BEGIN IMMEDIATE and
// commits. On error the transaction is rolled back on a background context so
// the rollback still runs when ctx is done.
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

// CreateRun implements Store.
func (s *SQLiteStore) CreateRun(ctx context.Context, r Run) error {
	enc, err := prepareRun(&r)
	if err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, sqliteStmts.insert, runArgs(&r, enc)...); err != nil {
		return fmt.Errorf("journal: create run: %w", err)
	}
	return nil
}

// UpdateRun implements Store.
func (s *SQLiteStore) UpdateRun(ctx context.Context, id string, fn func(r *Run) error) error {
	return runInImmediateTx(ctx, s.db, "update", func(conn *sql.Conn) error {
		return updateRunInTx(ctx, conn, sqliteStmts.selectByID, sqliteStmts.update, id, fn)
	})
}

// TouchActor implements Store.
func (s *SQLiteStore) TouchActor(ctx context.Context, actorName string, at time.Time) error {
	return touchActor(ctx, s.db, actorName, at, questionPh)
}

// PruneRuns implements Store.
func (s *SQLiteStore) PruneRuns(ctx context.Context, before time.Time, terminal ...RunStatus) (int, error) {
	return pruneRuns(ctx, s.db, questionPh, before, terminal)
}

// DeleteActorActivity implements Store.
func (s *SQLiteStore) DeleteActorActivity(ctx context.Context, actorName string) error {
	return deleteActorActivity(ctx, s.db, actorName, questionPh)
}
