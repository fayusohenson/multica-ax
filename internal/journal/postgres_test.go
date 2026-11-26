package journal

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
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
func newTestPostgresStore(t *testing.T, url string) *PostgresStore {
	t.Helper()
	ctx := context.Background()
	s, err := NewPostgres(ctx, url, "test-"+uniquePostgresInstanceID())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	_, err = s.db.ExecContext(ctx, `TRUNCATE runs, actor_activity`)
	require.NoError(t, err)
	return s
}

func TestPostgresCreateAndUpdateRun(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	sentAt := time.Now().UTC().Add(-time.Minute)
	r := mkRun("pg-run-1", "claimed")
	r.ProviderSessionID = "sess-1"
	r.BootstrapDone = true
	r.IssueRevision = "rev-1"
	r.EventCursor = "7"
	r.FinalText = "first line\nsecond line"
	r.CrashRetries = 2
	// A nested payload with unicode, a JSON-escaped newline in a string value,
	// and real newline bytes from pretty-printing proves BYTEA stores arbitrary
	// bytes, not just the empty object.
	payload := json.RawMessage("{\n  \"nested\": {\"text\": \"héllo 🌍\", \"line\": \"first\\nsecond\"},\n  \"tags\": [\"a\", \"b\"]\n}")
	r.Payload = payload
	r.PendingSubmit = &PendingSubmit{
		PendingID:     "pending-1",
		ProviderMsgID: "prov-msg-1",
		Text:          "hello",
		SentAt:        sentAt,
	}
	deadline := time.Now().UTC().Add(time.Hour)
	r.Deadline = deadline
	// UpdatedAt is zero: CreateRun must default it to now.

	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "pg-run-1")
	require.NoError(t, err)
	require.Equal(t, "pg-run-1", got.ID)
	require.Equal(t, "task-pg-run-1", got.TaskID)
	require.Equal(t, RunKind("chat"), got.Kind)
	require.Equal(t, "ws", got.WorkspaceID)
	require.Equal(t, "agent", got.AgentID)
	require.Equal(t, "p", got.Profile)
	require.Equal(t, "fp", got.Fingerprint)
	require.Equal(t, "alice", got.ActorName)
	require.Equal(t, "sess-1", got.ProviderSessionID)
	require.True(t, got.BootstrapDone)
	require.Equal(t, "rev-1", got.IssueRevision)
	require.Equal(t, RunStatus("claimed"), got.Status)
	require.Equal(t, "7", got.EventCursor)
	require.Equal(t, "first line\nsecond line", got.FinalText)
	require.Equal(t, 2, got.CrashRetries)
	require.NotNil(t, got.PendingSubmit)
	require.Equal(t, "pending-1", got.PendingSubmit.PendingID)
	require.Equal(t, "prov-msg-1", got.PendingSubmit.ProviderMsgID)
	require.Equal(t, "hello", got.PendingSubmit.Text)
	require.Equal(t, sentAt, got.PendingSubmit.SentAt.UTC())
	require.Equal(t, deadline, got.Deadline)
	// SanitizePayload re-encodes (compact, sorted keys) before storage, so the
	// stored bytes are the sanitized form, not the pretty input.
	require.Equal(t, SanitizePayload(payload), got.Payload, "payload bytes round-trip through BYTEA")
	require.JSONEq(t, string(payload), string(got.Payload))
	require.Contains(t, string(got.Payload), "héllo 🌍")
	// Pretty-printing whitespace is re-encoded structure; the meaningful byte
	// fidelity is inside string values, which sanitizeValue preserves.
	require.Contains(t, string(got.Payload), `first\nsecond`, "JSON-escaped newline survives")
	require.False(t, got.UpdatedAt.IsZero(), "CreateRun defaults UpdatedAt")
	require.WithinDuration(t, time.Now().UTC(), got.UpdatedAt, time.Minute)
	before := got.UpdatedAt

	time.Sleep(2 * time.Millisecond)

	require.NoError(t, s.UpdateRun(ctx, "pg-run-1", func(r *Run) error {
		r.Status = "submitting"
		r.ProviderSessionID = "sess-2"
		r.BootstrapDone = false
		r.IssueRevision = "rev-2"
		r.EventCursor = "9"
		r.FinalText = "updated text"
		r.CrashRetries++
		r.PendingSubmit.ProviderMsgID = "prov-msg-2"
		return nil
	}))

	got, err = s.Run(ctx, "pg-run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("submitting"), got.Status)
	require.Equal(t, "sess-2", got.ProviderSessionID)
	require.False(t, got.BootstrapDone)
	require.Equal(t, "rev-2", got.IssueRevision)
	require.Equal(t, "9", got.EventCursor)
	require.Equal(t, "updated text", got.FinalText)
	require.Equal(t, 3, got.CrashRetries)
	require.NotNil(t, got.PendingSubmit)
	require.Equal(t, "prov-msg-2", got.PendingSubmit.ProviderMsgID)
	require.Equal(t, deadline, got.Deadline, "deadline is preserved by UpdateRun")
	require.True(t, got.UpdatedAt.After(before), "UpdateRun bumps UpdatedAt")

	byStatus, err := s.RunsByStatus(ctx, "submitting")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	require.Equal(t, "prov-msg-2", byStatus[0].PendingSubmit.ProviderMsgID)
	require.Equal(t, "sess-2", byStatus[0].ProviderSessionID)
}

func TestPostgresCreateRunExplicitUpdatedAtAndDuplicate(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	at := time.Now().UTC().Add(-time.Hour).Round(0)
	r := mkRun("pg-dup", "claimed")
	r.UpdatedAt = at
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "pg-dup")
	require.NoError(t, err)
	require.Equal(t, at, got.UpdatedAt, "explicit UpdatedAt is preserved")

	err = s.CreateRun(ctx, r)
	require.Error(t, err, "duplicate id must fail")
}

func TestPostgresUpdateRunAtomicOnFnError(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	require.NoError(t, s.CreateRun(ctx, mkRun("pg-atomic", "claimed")))

	sentinel := os.ErrPermission
	err := s.UpdateRun(ctx, "pg-atomic", func(r *Run) error {
		r.Status = "submitting"
		r.CrashRetries = 7
		r.FinalText = "should not persist"
		r.PendingSubmit = &PendingSubmit{PendingID: "nope", Text: "nope"}
		return sentinel
	})
	require.Equal(t, sentinel, err, "must return exactly fn's error")

	got, err := s.Run(ctx, "pg-atomic")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status, "run is unchanged after fn error")
	require.Zero(t, got.CrashRetries)
	require.Empty(t, got.FinalText)
	require.Nil(t, got.PendingSubmit)

	err = s.UpdateRun(ctx, "pg-missing", func(_ *Run) error { return nil })
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestPostgresRunMissingReturnsErrNoRows(t *testing.T) {
	url := postgresTestURL(t)
	s := newTestPostgresStore(t, url)

	_, err := s.Run(context.Background(), "pg-nope")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestPostgresRunsByStatus(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	base := time.Now().UTC().Add(-time.Hour).Round(0)
	doneOld := mkRun("done-old", "done")
	doneOld.UpdatedAt = base
	doneTie := mkRun("done-tie", "done")
	doneTie.UpdatedAt = base // same timestamp: id breaks the tie
	doneNew := mkRun("done-new", "done")
	doneNew.UpdatedAt = base.Add(2 * time.Minute)
	claimed := mkRun("claimed-1", "claimed")
	claimed.UpdatedAt = base.Add(time.Minute)

	for _, r := range []Run{doneNew, doneOld, claimed, doneTie} {
		require.NoError(t, s.CreateRun(ctx, r))
	}

	done, err := s.RunsByStatus(ctx, "done")
	require.NoError(t, err)
	require.Len(t, done, 3)
	require.Equal(t, []string{"done-old", "done-tie", "done-new"}, []string{
		done[0].ID, done[1].ID, done[2].ID,
	}, "ordered by updated_at then id")

	multi, err := s.RunsByStatus(ctx, "done", "claimed")
	require.NoError(t, err)
	require.Len(t, multi, 4)
	require.Equal(t, []string{"done-old", "done-tie", "claimed-1", "done-new"}, []string{
		multi[0].ID, multi[1].ID, multi[2].ID, multi[3].ID,
	})

	none, err := s.RunsByStatus(ctx, "failed")
	require.NoError(t, err)
	require.Empty(t, none)

	empty, err := s.RunsByStatus(ctx)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestPostgresLatestReadyRunByActor(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	got, ok, err := s.LatestReadyRunByActor(ctx, "nobody")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, Run{}, got)

	base := time.Now().UTC().Add(-time.Hour).Round(0)
	older := mkRun("pg-older", "claimed")
	older.ActorName = "actor-latest"
	older.UpdatedAt = base
	newer := mkRun("pg-newer", "done")
	newer.ActorName = "actor-latest"
	newer.UpdatedAt = base.Add(time.Minute)
	other := mkRun("pg-other", "claimed")
	other.ActorName = "actor-other"
	other.UpdatedAt = base.Add(2 * time.Minute)
	// A run that failed before its task was ready journaled no fingerprint.
	unready := mkRun("pg-unready", "failed")
	unready.ActorName = "actor-latest"
	unready.Fingerprint = ""
	unready.UpdatedAt = base.Add(3 * time.Minute)

	for _, r := range []Run{other, older, newer, unready} {
		require.NoError(t, s.CreateRun(ctx, r))
	}

	got, ok, err = s.LatestReadyRunByActor(ctx, "actor-latest")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "pg-newer", got.ID)
	require.Equal(t, RunStatus("done"), got.Status)
}

func TestPostgresTouchActorUpsertsActivity(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	// No row: the actor is invisible to sweep cutoffs.
	stale, err := s.StaleActors(ctx, time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	require.NotContains(t, stale, "alice")

	now := time.Now().UTC().Round(0)
	require.NoError(t, s.TouchActor(ctx, "alice", now))
	stale, err = s.StaleActors(ctx, now.Add(30*time.Second))
	require.NoError(t, err)
	require.Contains(t, stale, "alice")

	// Touch is an upsert: a second call overwrites the timestamp, moving the
	// activity past the earlier cutoff.
	later := now.Add(2 * time.Minute)
	require.NoError(t, s.TouchActor(ctx, "alice", later))
	stale, err = s.StaleActors(ctx, now.Add(30*time.Second))
	require.NoError(t, err)
	require.NotContains(t, stale, "alice")
	stale, err = s.StaleActors(ctx, later.Add(time.Minute))
	require.NoError(t, err)
	require.Contains(t, stale, "alice")
}

func TestPostgresStaleActorsAndDeleteActorActivity(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)
	now := time.Now().UTC()

	require.NoError(t, s.TouchActor(ctx, "old", now.Add(-8*24*time.Hour)))
	require.NoError(t, s.TouchActor(ctx, "edge", now.Add(-7*24*time.Hour)))
	require.NoError(t, s.TouchActor(ctx, "live", now.Add(-time.Minute)))

	stale, err := s.StaleActors(ctx, now.Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, []string{"old"}, stale, "only actors strictly older than the cutoff are stale")

	require.NoError(t, s.DeleteActorActivity(ctx, "old"))

	// Deleting an absent row is a no-op.
	require.NoError(t, s.DeleteActorActivity(ctx, "never-there"))

	stale, err = s.StaleActors(ctx, now.Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.Empty(t, stale)
}

func TestPostgresRunUsageAndTurnCompleted(t *testing.T) {
	testRunUsageAndTurnCompletedRoundTrip(t, newTestPostgresStore(t, postgresTestURL(t)))
}

func TestPostgresPruneRuns(t *testing.T) {
	testPruneRuns(t, newTestPostgresStore(t, postgresTestURL(t)))
}

func TestPostgresAddsColumnsMissingFromOlderJournal(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)
	require.NoError(t, s.CreateRun(ctx, mkRun("pg-run-old", "done")))
	_, err := s.db.ExecContext(ctx, `ALTER TABLE runs DROP COLUMN usage, DROP COLUMN turn_completed, DROP COLUMN usage_reported`)
	require.NoError(t, err)

	reopened, err := NewPostgres(ctx, url, "test-"+uniquePostgresInstanceID())
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.Run(ctx, "pg-run-old")
	require.NoError(t, err)
	require.Nil(t, got.Usage)
	require.False(t, got.TurnCompleted)
	require.False(t, got.UsageReported)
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
	stores := []*PostgresStore{first, second}
	errCh := make(chan error, updates)
	var wg sync.WaitGroup
	for i := range updates {
		wg.Go(func() {
			errCh <- stores[i%len(stores)].UpdateRun(ctx, "pg-concurrent", func(r *Run) error {
				r.CrashRetries++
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
	// committed row and overwrite each other, so CrashRetries would be < 20.
	require.Equal(t, updates, got.CrashRetries, "every read-modify-write must be serialized")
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

	_, err = NewPostgres(ctx, url, id)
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

func TestPostgresWritesFailFastAfterLockLoss(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()
	s := newTestPostgresStore(t, url)

	// Simulate a failover: the lock session ends, so this store no longer
	// holds the advisory lock while its pool reconnects transparently.
	require.NoError(t, s.lockConn.Close())
	s.lockConn = nil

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
		`SELECT pg_try_advisory_lock($1)`, s.lockKey).Scan(&acquired))
	require.True(t, acquired)
	requireWritesFail()

	// Normal operation resumes once the lock is held again.
	require.NoError(t, imposter.Close())
	s.lockConn, err = s.db.Conn(ctx)
	require.NoError(t, err)
	require.NoError(t, s.lockConn.QueryRowContext(ctx,
		`SELECT pg_try_advisory_lock($1)`, s.lockKey).Scan(&acquired))
	require.True(t, acquired)
	require.NoError(t, s.CreateRun(ctx, mkRun("pg-lostlock", "claimed")))
	require.NoError(t, s.TouchActor(ctx, "pg-lostlock-actor", time.Now().UTC()))
	stale, err := s.StaleActors(ctx, time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	require.Contains(t, stale, "pg-lostlock-actor", "the revalidated TouchActor must have written the activity row")
	require.NoError(t, s.DeleteActorActivity(ctx, "pg-lostlock-actor"))
	stale, err = s.StaleActors(ctx, time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	require.NotContains(t, stale, "pg-lostlock-actor", "the revalidated DeleteActorActivity must have removed the row")
}

func TestPostgresEmptyInstanceIDDefaults(t *testing.T) {
	url := postgresTestURL(t)
	ctx := context.Background()

	first, err := NewPostgres(ctx, url, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })

	// The empty ID maps to the documented default "multica-ax", so a
	// second empty-ID store must collide with it.
	_, err = NewPostgres(ctx, url, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "journal: journal is locked by another instance")
}

func TestPostgresPing(t *testing.T) {
	url := postgresTestURL(t)
	s := newTestPostgresStore(t, url)
	require.NoError(t, s.Ping(context.Background()))

	require.NoError(t, s.Close())
	require.Error(t, s.Ping(context.Background()), "a closed store cannot be ready")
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

	_, err := s.db.ExecContext(ctx, `UPDATE schema_version SET version = 2`)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = s.db.ExecContext(ctx, `UPDATE schema_version SET version = 1`) })
	_, err = NewPostgres(ctx, url, "test-"+uniquePostgresInstanceID())
	require.ErrorContains(t, err, "schema version 2 is newer")
}
