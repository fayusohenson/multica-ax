package journal

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestStore(t *testing.T) *SQLStore {
	t.Helper()
	s, err := NewSQLite(filepath.Join(t.TempDir(), "journal.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSQLitePathWithURIReservedCharacters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal ?#%db.db")
	s, err := NewSQLite(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-uri", "claimed")))
	got, err := s.Run(ctx, "run-uri")
	require.NoError(t, err)
	require.Equal(t, "run-uri", got.ID)

	_, err = os.Stat(path)
	require.NoError(t, err, "the database file must exist at the literal path")
}

func TestFileLockRejectsSecondProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	s1, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s1.Close() }()

	_, err = NewSQLite(path)
	require.ErrorContains(t, err, "journal: journal directory is locked by another process")
	require.ErrorContains(t, err, "(holder pid ")
	holder, err := os.ReadFile(path + ".lock")
	require.NoError(t, err)
	require.Regexp(t, `^pid \d+$`, strings.TrimSpace(string(holder)))

	require.NoError(t, s1.Close())
	s2, err := NewSQLite(path)
	require.NoError(t, err, "Close releases the lock")
	require.NoError(t, s2.Close())
}

func TestFilePermissions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")
	s, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), fi.Mode().Perm())

	di, err := os.Stat(dir)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0700), di.Mode().Perm())
}

func TestSQLiteSchemaVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	s, err := NewSQLite(path)
	require.NoError(t, err)
	var v int
	require.NoError(t, s.db.QueryRow(`PRAGMA user_version`).Scan(&v))
	require.Equal(t, schemaVersion, v)
	require.NoError(t, s.Close())

	for _, other := range []int{schemaVersion - 1, schemaVersion + 1} {
		db, err := sql.Open("sqlite", "file:"+path)
		require.NoError(t, err)
		_, err = db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, other))
		require.NoError(t, err)
		require.NoError(t, db.Close())
		_, err = NewSQLite(path)
		require.ErrorContains(t, err, fmt.Sprintf("schema version %d does not match", other))
	}
}

func TestMalformedRowReturnsError(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-corrupt", "claimed")))

	valid := timeStr(time.Now())
	for _, tc := range []struct{ doc, updatedAt, want string }{
		{`{"deadline":"not-a-timestamp"}`, valid, "journal: decode run"},
		{`{not json`, valid, "journal: decode run"},
		{`{}`, "garbage", "journal: parse updated_at"},
		{`{}`, "2026-01-02T03:04:05Z", "journal: parse updated_at"},
	} {
		_, err := s.db.Exec(`UPDATE runs SET doc=?, updated_at=? WHERE id='run-corrupt'`, tc.doc, tc.updatedAt)
		require.NoError(t, err)
		_, err = s.Run(ctx, "run-corrupt")
		require.ErrorContains(t, err, tc.want)
		_, err = s.RunsByStatus(ctx, "claimed")
		require.ErrorContains(t, err, tc.want)
	}
}
