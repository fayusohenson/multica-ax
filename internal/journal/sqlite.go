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

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

var sqliteDialect = newDialect(dialect{
	ph:       func(int) string { return "?" },
	updateTx: immediateTx,
})

// NewSQLite opens or creates the journal at path (directory 0700, file 0600).
// The store holds an exclusive flock on <path>.lock for its lifetime so a
// second process opening the same journal fails immediately.
func NewSQLite(path string) (_ *SQLStore, err error) {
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
			_ = fileLock{lock}.release()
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

	err = migrate(context.Background(), db, func() (int, error) {
		var version int
		if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
			return 0, fmt.Errorf("journal: read schema version: %w", err)
		}
		return version, nil
	}, func() error {
		if _, err := db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
			return fmt.Errorf("journal: set schema version: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0600); err != nil {
		return nil, fmt.Errorf("journal: chmod database: %w", err)
	}
	return &SQLStore{db: db, d: sqliteDialect, lock: fileLock{lock}}, nil
}

// fileLock is the flock NewSQLite holds; another process cannot take it while
// this one lives, so writes need no check.
type fileLock struct{ f *os.File }

func (fileLock) check(context.Context) error { return nil }

func (l fileLock) release() error {
	err := syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	return err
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

// immediateTx runs fn on the pool's connection inside BEGIN IMMEDIATE and
// commits. On error the transaction is rolled back on a background context so
// the rollback still runs when ctx is done.
func immediateTx(ctx context.Context, db *sql.DB, fn func(runExecutor) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("journal: acquire conn for update: %w", err)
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
		return fmt.Errorf("journal: commit update: %w", err)
	}
	committed = true
	return nil
}
