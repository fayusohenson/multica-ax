package journal

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// These tests need JOURNAL_POSTGRES_TEST_URL and skip without it. They share
// one database and truncate it, so they must not run in parallel.

// postgresTestURL returns JOURNAL_POSTGRES_TEST_URL or skips the test.
func postgresTestURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("JOURNAL_POSTGRES_TEST_URL")
	if url == "" {
		t.Skip("JOURNAL_POSTGRES_TEST_URL not set")
	}
	return url
}

var pgStoreSeq atomic.Int64

func uniquePostgresInstanceID() string {
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), pgStoreSeq.Add(1))
}

// newTestPostgresStore opens a store with a unique instance ID and TRUNCATEs
// the journal tables: point JOURNAL_POSTGRES_TEST_URL only at a disposable
// database.
func newTestPostgresStore(t *testing.T, url string) *SQLStore {
	t.Helper()
	ctx := context.Background()
	s, err := NewPostgres(ctx, url, "test-"+uniquePostgresInstanceID())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	_, err = s.db.ExecContext(ctx, `TRUNCATE runs, actor_activity`)
	require.NoError(t, err)
	return s
}

func TestPostgresConcurrentSameRowUpdates(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()

	first := newTestPostgresStore(t, url)
	// A second store with a distinct instance ID: the advisory lock is per
	// instance, so both stores may operate on the same journal concurrently.
	second, err := NewPostgres(ctx, url, "test-concurrent-"+uniquePostgresInstanceID())
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.Close() })

	require.NoError(t, first.CreateRun(ctx, mkRun("pg-concurrent", "claimed")))
	created, err := first.Run(ctx, "pg-concurrent")
	require.NoError(t, err)
	require.False(t, created.UpdatedAt.IsZero())

	time.Sleep(2 * time.Millisecond)

	const updates = 20
	stores := []*SQLStore{first, second}
	errCh := make(chan error, updates)
	var wg sync.WaitGroup
	for i := range updates {
		wg.Go(func() {
			errCh <- stores[i%len(stores)].UpdateRun(ctx, "pg-concurrent", func(r *Run) error {
				c, _ := strconv.Atoi(r.EventCursor)
				r.EventCursor = strconv.Itoa(c + 1)
				return nil
			})
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	got, err := first.Run(ctx, "pg-concurrent")
	require.NoError(t, err)
	// Without FOR UPDATE, concurrent READ COMMITTED transactions read the same
	// committed row and overwrite each other, so the counter would be < 20.
	require.Equal(t, strconv.Itoa(updates), got.EventCursor, "every read-modify-write must be serialized")
	require.False(t, got.UpdatedAt.IsZero())
	require.True(t, got.UpdatedAt.After(created.UpdatedAt), "UpdatedAt advanced past create time")
}

func TestPostgresDSNNotLeakedInError(t *testing.T) {
	// Not gated: a closed port fails fast and must never echo the password.
	ctx := context.Background()
	dsn := "postgres://u:supersecret@127.0.0.1:1/db?sslmode=disable"

	_, err := NewPostgres(ctx, dsn, "test-dsn-leak")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "supersecret")
}

func TestPostgresAdvisoryLock(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	id := "test-" + uniquePostgresInstanceID()

	first, err := NewPostgres(ctx, url, id)
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })

	_, err = newPostgres(ctx, url, id, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "journal: journal is locked by another instance")

	second, err := NewPostgres(ctx, url, id+"-other")
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.Close() })

	require.NoError(t, first.Close())
	third, err := NewPostgres(ctx, url, id)
	require.NoError(t, err)
	require.NoError(t, third.Close())
}

func TestPostgresWaitsForLock(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	id := "test-" + uniquePostgresInstanceID()

	first, err := NewPostgres(ctx, url, id)
	require.NoError(t, err)
	time.AfterFunc(100*time.Millisecond, func() { _ = first.Close() })

	second, err := newPostgres(ctx, url, id, 10*time.Second)
	require.NoError(t, err)
	require.NoError(t, second.Close())
}

func TestPostgresWritesFailFastAfterLockLoss(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	// Simulate a failover: the lock session ends, so this store no longer
	// holds the advisory lock while its pool reconnects transparently.
	lock := s.lock.(*advisoryLock)
	require.NoError(t, lock.conn.Close())
	lock.conn = nil

	requireWritesFail := func() {
		t.Helper()
		require.ErrorIs(t, s.CreateRun(ctx, mkRun("pg-lostlock", "claimed")), errLostJournalLock)
		require.ErrorIs(t, s.UpdateRun(ctx, "pg-lostlock", func(*Run) error { return nil }), errLostJournalLock)
		require.ErrorIs(t, s.TouchActor(ctx, "pg-lostlock-actor", time.Now().UTC()), errLostJournalLock)
		require.ErrorIs(t, s.DeleteActorActivity(ctx, "pg-lostlock-actor"), errLostJournalLock)
	}
	// No holder at all: the store is lock-less and must not serve.
	requireWritesFail()

	// Another replica re-acquired the lock on the new primary.
	imposter, err := s.db.Conn(ctx)
	require.NoError(t, err)
	var acquired bool
	require.NoError(t, imposter.QueryRowContext(ctx,
		`SELECT pg_try_advisory_lock($1)`, lock.key).Scan(&acquired))
	require.True(t, acquired)
	requireWritesFail()

	// Normal operation resumes once the lock is held again.
	require.NoError(t, imposter.Close())
	lock.conn, err = s.db.Conn(ctx)
	require.NoError(t, err)
	require.NoError(t, lock.conn.QueryRowContext(ctx,
		`SELECT pg_try_advisory_lock($1)`, lock.key).Scan(&acquired))
	require.True(t, acquired)
	require.NoError(t, s.CreateRun(ctx, mkRun("pg-lostlock", "claimed")))
	require.NoError(t, s.TouchActor(ctx, "pg-lostlock-actor", time.Now().UTC()))
	actors, err := s.Actors(ctx)
	require.NoError(t, err)
	require.Contains(t, actors, "pg-lostlock-actor", "the revalidated TouchActor must have written the activity row")
	require.NoError(t, s.DeleteActorActivity(ctx, "pg-lostlock-actor"))
	actors, err = s.Actors(ctx)
	require.NoError(t, err)
	require.NotContains(t, actors, "pg-lostlock-actor", "the revalidated DeleteActorActivity must have removed the row")
}

func TestPostgresEmptyInstanceIDDefaults(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()

	first, err := NewPostgres(ctx, url, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })

	// The empty ID maps to the documented default "multica-ax", so a
	// second empty-ID store must collide with it.
	_, err = newPostgres(ctx, url, "", 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "journal: journal is locked by another instance")
}

// pgx closes a conn whose query is cancelled; the lock probe must not be.
func TestPostgresCancelledWriteKeepsLock(t *testing.T) {
	url := postgresTestURL(t)
	s := newTestPostgresStore(t, url)

	for i := range 50 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i*20)*time.Microsecond)
		_ = s.TouchActor(ctx, "pg-cancel-actor", time.Now().UTC())
		cancel()
	}
	require.NoError(t, s.TouchActor(context.Background(), "pg-cancel-actor", time.Now().UTC()))
}

func TestPostgresSchemaVersion(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	var v int
	require.NoError(t, s.db.QueryRowContext(ctx, `SELECT max(version) FROM schema_version`).Scan(&v))
	require.Equal(t, schemaVersion, v)

	t.Cleanup(func() {
		_, _ = s.db.ExecContext(ctx, `UPDATE schema_version SET version = `+strconv.Itoa(schemaVersion))
	})
	for _, other := range []int{schemaVersion - 1, schemaVersion + 1} {
		_, err := s.db.ExecContext(ctx, `UPDATE schema_version SET version = $1`, other)
		require.NoError(t, err)
		_, err = NewPostgres(ctx, url, "test-"+uniquePostgresInstanceID())
		require.ErrorContains(t, err, fmt.Sprintf("schema version %d does not match", other))
	}
}
