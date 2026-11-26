package journal

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

func newTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	s, err := NewSQLite(filepath.Join(t.TempDir(), "journal.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mkRun(id string, status RunStatus) Run {
	return Run{
		ID:          id,
		TaskID:      "task-" + id,
		Kind:        "chat",
		WorkspaceID: "ws",
		AgentID:     "agent",
		Profile:     "p",
		Fingerprint: "fp",
		ActorName:   "alice",
		Status:      status,
		Payload:     json.RawMessage(`{}`),
		Deadline:    time.Now().UTC().Add(time.Hour),
	}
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
	require.Equal(t, "task-run-uri", got.TaskID)

	_, err = os.Stat(path)
	require.NoError(t, err, "the database file must exist at the literal path")
}

func TestRunFieldsRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-1", "claimed")
	r.ProviderSessionID = "sess-1"
	r.EventCursor = "7"
	r.FinalText = "first line\nsecond line"
	r.CrashRetries = 1
	r.PendingSubmit = &PendingSubmit{PendingID: "pending-1", ProviderMsgID: "prov-msg-1", Text: "hello", SentAt: time.Now().UTC()}
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status)
	require.Equal(t, "sess-1", got.ProviderSessionID)
	require.False(t, got.BootstrapDone)
	require.Equal(t, "7", got.EventCursor)
	require.Equal(t, "first line\nsecond line", got.FinalText)
	require.Equal(t, 1, got.CrashRetries)
	require.Equal(t, *r.PendingSubmit, *got.PendingSubmit)
	require.NotZero(t, got.UpdatedAt)
	before := got.UpdatedAt

	time.Sleep(time.Millisecond)
	require.NoError(t, s.UpdateRun(ctx, "run-1", func(r *Run) error {
		r.Status = "submitting"
		r.ProviderSessionID = "sess-2"
		r.BootstrapDone = true
		r.FinalText = "updated"
		r.CrashRetries++
		r.PendingSubmit.ProviderMsgID = "prov-msg-2"
		return nil
	}))

	byStatus, err := s.RunsByStatus(ctx, "submitting")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	got = byStatus[0]
	require.Equal(t, "sess-2", got.ProviderSessionID)
	require.True(t, got.BootstrapDone)
	require.Equal(t, "7", got.EventCursor)
	require.Equal(t, "updated", got.FinalText)
	require.Equal(t, 2, got.CrashRetries)
	require.Equal(t, "prov-msg-2", got.PendingSubmit.ProviderMsgID)
	require.True(t, got.UpdatedAt.After(before), "UpdateRun bumps UpdatedAt")
}

func TestRunUsageAndTurnCompletedRoundTrip(t *testing.T) {
	testRunUsageAndTurnCompletedRoundTrip(t, newTestStore(t))
}

// testRunUsageAndTurnCompletedRoundTrip runs against both backends.
func testRunUsageAndTurnCompletedRoundTrip(t *testing.T, s Store) {
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-usage", "streaming")))
	got, err := s.Run(ctx, "run-usage")
	require.NoError(t, err)
	require.Nil(t, got.Usage)
	require.False(t, got.TurnCompleted)
	require.False(t, got.UsageReported)

	usage := []agentapi.Usage{{Model: "m1", InputTokens: 10, OutputTokens: 5, CacheReadTokens: 2, CacheWriteTokens: 1, CostUSDTicks: 7}}
	require.NoError(t, s.UpdateRun(ctx, "run-usage", func(r *Run) error {
		r.Usage = append(r.Usage, usage...)
		r.TurnCompleted = true
		return nil
	}))
	require.NoError(t, s.UpdateRun(ctx, "run-usage", func(r *Run) error {
		r.Usage = append(r.Usage, agentapi.Usage{Model: "m2", OutputTokens: 3})
		r.UsageReported = true
		return nil
	}))
	got, err = s.Run(ctx, "run-usage")
	require.NoError(t, err)
	require.Equal(t, append(usage, agentapi.Usage{Model: "m2", OutputTokens: 3}), got.Usage)
	require.True(t, got.TurnCompleted)
	require.True(t, got.UsageReported)
}

func TestSQLiteAddsColumnsMissingFromOlderJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	s, err := NewSQLite(path)
	require.NoError(t, err)
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-old", "done")))
	// An older build's journal has none of these columns.
	for _, col := range []string{"usage", "turn_completed", "usage_reported"} {
		_, err = s.db.Exec(`ALTER TABLE runs DROP COLUMN ` + col)
		require.NoError(t, err)
	}
	require.NoError(t, s.Close())

	s, err = NewSQLite(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	got, err := s.Run(ctx, "run-old")
	require.NoError(t, err)
	require.Nil(t, got.Usage)
	require.False(t, got.TurnCompleted)
	require.False(t, got.UsageReported)
	require.NoError(t, s.UpdateRun(ctx, "run-old", func(r *Run) error {
		r.TurnCompleted = true
		r.UsageReported = true
		return nil
	}))
}

func TestRunsPersistSanitizedPayload(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const leaky = `{"note":"keep","github_token":"leak"}`

	created := mkRun("run-create", "claimed")
	created.Payload = json.RawMessage(leaky)
	require.NoError(t, s.CreateRun(ctx, created))

	require.NoError(t, s.CreateRun(ctx, mkRun("run-update", "claimed")))
	require.NoError(t, s.UpdateRun(ctx, "run-update", func(r *Run) error {
		r.Payload = json.RawMessage(leaky)
		return nil
	}))

	for _, id := range []string{"run-create", "run-update"} {
		got, err := s.Run(ctx, id)
		require.NoError(t, err)
		require.JSONEq(t, `{"note":"keep"}`, string(got.Payload), id)
	}
}

func TestRunStatementsCoverAllColumns(t *testing.T) {
	stmts := []runStatements{sqliteStmts, pgStmts}
	for _, st := range stmts {
		for _, stmt := range []string{st.insert, st.update, st.selectByID, st.latestReadyByActor} {
			for _, col := range runColumns {
				require.Contains(t, stmt, col, "statement %q missing column %q", stmt, col)
			}
		}
	}
	for _, col := range runColumns {
		require.Contains(t, sqliteSchema, col)
		require.Contains(t, postgresSchema, col)
	}
	require.Contains(t, sqliteSchema, "payload BLOB NOT NULL")
	require.Contains(t, postgresSchema, "payload BYTEA NOT NULL")
	require.True(t, strings.HasSuffix(pgStmts.update, "WHERE id=$22"), pgStmts.update)
}

func TestLatestReadyRunByActor(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	got, ok, err := s.LatestReadyRunByActor(ctx, "nobody")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, Run{}, got)

	base := time.Now().UTC()
	older := mkRun("run-older", "claimed")
	older.ActorName = "actor-latest"
	older.UpdatedAt = base
	newer := mkRun("run-newer", "done")
	newer.ActorName = "actor-latest"
	newer.UpdatedAt = base.Add(time.Minute)
	other := mkRun("run-other", "claimed")
	other.ActorName = "actor-other"
	other.UpdatedAt = base.Add(2 * time.Minute)
	// A run that failed before its task was ready journaled no fingerprint.
	unready := mkRun("run-unready", "failed")
	unready.ActorName = "actor-latest"
	unready.Fingerprint = ""
	unready.UpdatedAt = base.Add(3 * time.Minute)
	for _, r := range []Run{other, older, newer, unready} {
		require.NoError(t, s.CreateRun(ctx, r))
	}

	got, ok, err = s.LatestReadyRunByActor(ctx, "actor-latest")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "run-newer", got.ID)
	require.Equal(t, RunStatus("done"), got.Status)
}

func TestActorActivity(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	cutoff := now.Add(-7 * 24 * time.Hour)

	require.NoError(t, s.TouchActor(ctx, "old", now.Add(-8*24*time.Hour)))
	require.NoError(t, s.TouchActor(ctx, "edge", cutoff))
	require.NoError(t, s.TouchActor(ctx, "live", now.Add(-time.Minute)))

	stale, err := s.StaleActors(ctx, cutoff)
	require.NoError(t, err)
	require.Equal(t, []string{"old"}, stale, "only actors strictly older than the cutoff are stale")

	// TouchActor upserts.
	require.NoError(t, s.TouchActor(ctx, "old", now))
	stale, err = s.StaleActors(ctx, cutoff)
	require.NoError(t, err)
	require.Empty(t, stale)
	stale, err = s.StaleActors(ctx, now.Add(time.Second))
	require.NoError(t, err)
	require.Equal(t, []string{"edge", "live", "old"}, stale)

	require.NoError(t, s.DeleteActorActivity(ctx, "old"))
	require.NoError(t, s.DeleteActorActivity(ctx, "never-there"))
	stale, err = s.StaleActors(ctx, now.Add(time.Second))
	require.NoError(t, err)
	require.Equal(t, []string{"edge", "live"}, stale)
}

func TestPruneRuns(t *testing.T) {
	testPruneRuns(t, newTestStore(t))
}

// testPruneRuns runs against both backends.
func testPruneRuns(t *testing.T, s Store) {
	ctx := context.Background()
	old := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	cutoff := old.Add(24 * time.Hour)
	run := func(id, actor string, status RunStatus, fingerprint string, at time.Time) {
		r := mkRun(id, status)
		r.ActorName, r.Fingerprint, r.UpdatedAt = actor, fingerprint, at
		require.NoError(t, s.CreateRun(ctx, r))
	}
	// live has an activity row: its latest ready run stays, even though an
	// unready run is newer.
	run("live-old-done", "live", "done", "fp", old)
	run("live-old-failed", "live", "failed", "fp", old.Add(time.Minute))
	run("live-latest", "live", "cancelled", "fp", old.Add(2*time.Minute))
	run("live-unready", "live", "failed", "", old.Add(3*time.Minute))
	run("live-recent", "busy", "done", "fp", cutoff.Add(time.Hour))
	run("live-streaming", "busy", "streaming", "fp", old)
	// reaped has no activity row: every old terminal run goes.
	run("reaped-1", "reaped", "done", "fp", old)
	run("reaped-2", "reaped", "failed", "fp", old.Add(time.Minute))
	require.NoError(t, s.TouchActor(ctx, "live", cutoff))
	require.NoError(t, s.TouchActor(ctx, "busy", cutoff))

	n, err := s.PruneRuns(ctx, cutoff, "done", "failed", "cancelled")
	require.NoError(t, err)
	require.Equal(t, 5, n)

	var left []string
	for _, st := range []RunStatus{"done", "failed", "cancelled", "streaming"} {
		runs, err := s.RunsByStatus(ctx, st)
		require.NoError(t, err)
		for _, r := range runs {
			left = append(left, r.ID)
		}
	}
	require.ElementsMatch(t, []string{"live-latest", "live-recent", "live-streaming"}, left)
	latest, ok, err := s.LatestReadyRunByActor(ctx, "live")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "live-latest", latest.ID)

	n, err = s.PruneRuns(ctx, cutoff)
	require.NoError(t, err)
	require.Zero(t, n, "no statuses prunes nothing")
}

func TestUpdateRunAtomicOnFnError(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-1", "claimed")))

	sentinel := os.ErrPermission
	err := s.UpdateRun(ctx, "run-1", func(r *Run) error {
		r.Status = "submitting"
		return sentinel
	})
	require.Equal(t, sentinel, err, "must return exactly fn's error")

	got, err := s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status)

	err = s.UpdateRun(ctx, "missing", func(*Run) error { return nil })
	require.ErrorIs(t, err, sql.ErrNoRows)
	_, err = s.Run(ctx, "missing")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestCreateRunDuplicateIDFails(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-dup", "claimed")
	require.NoError(t, s.CreateRun(ctx, r))
	r.Status = "done"
	require.Error(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-dup")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status, "original row must be untouched")
}

func TestRunsByStatus(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	base := time.Now().UTC().Add(-time.Hour)
	for i, r := range []Run{mkRun("done-2", "done"), mkRun("claimed-1", "claimed"), mkRun("done-1", "done")} {
		r.UpdatedAt = base.Add(time.Duration(i) * time.Minute)
		require.NoError(t, s.CreateRun(ctx, r))
	}
	ids := func(runs []Run) []string {
		out := make([]string, len(runs))
		for i, r := range runs {
			out[i] = r.ID
		}
		return out
	}

	done, err := s.RunsByStatus(ctx, "done")
	require.NoError(t, err)
	require.Equal(t, []string{"done-2", "done-1"}, ids(done), "ordered by updated_at")

	multi, err := s.RunsByStatus(ctx, "done", "claimed")
	require.NoError(t, err)
	require.Equal(t, []string{"done-2", "claimed-1", "done-1"}, ids(multi))

	none, err := s.RunsByStatus(ctx, "failed")
	require.NoError(t, err)
	require.Empty(t, none)

	empty, err := s.RunsByStatus(ctx)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestSanitizePayload(t *testing.T) {
	tests := []struct{ in, want string }{
		{`{"a":1,"github_token":"x","nested":{"api_key":"secretval","ok":2}}`, `{"a":1,"nested":{"ok":2}}`},
		{`{"items":[{"password":"pw","keep":"v"},{"token":"t"}]}`, `{"items":[{"keep":"v"},{}]}`},
		{`{"API-KEY":"a","apiKey":"b","credential":"c","accessToken":"d","summary":"s"}`, `{"summary":"s"}`},
		{`{not json`, `{}`},
		{`{"token":"s3cr3t","keep":1`, `{}`},
	}
	for _, tt := range tests {
		require.JSONEq(t, tt.want, string(SanitizePayload(json.RawMessage(tt.in))), tt.in)
	}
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
	_, err = s.db.Exec(`PRAGMA user_version = 2`)
	require.NoError(t, err)
	require.NoError(t, s.Close())

	_, err = NewSQLite(path)
	require.ErrorContains(t, err, "schema version 2 is newer")
}

func TestConcurrentUpdateRunSerialize(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	const n = 20
	for i := range n {
		require.NoError(t, s.CreateRun(ctx, mkRun(fmt.Sprintf("run-%02d", i), "claimed")))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			errCh <- s.UpdateRun(ctx, fmt.Sprintf("run-%02d", i), func(r *Run) error {
				r.Status = "submitting"
				r.IssueRevision = fmt.Sprintf("rev-%d", i)
				return nil
			})
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err, "no concurrent writer may fail with SQLITE_BUSY")
	}

	for i := range n {
		got, err := s.Run(ctx, fmt.Sprintf("run-%02d", i))
		require.NoError(t, err)
		require.Equal(t, RunStatus("submitting"), got.Status)
		require.Equal(t, fmt.Sprintf("rev-%d", i), got.IssueRevision)
	}
}

func TestSQLitePing(t *testing.T) {
	s := newTestStore(t)
	require.NoError(t, s.Ping(context.Background()))
	require.NoError(t, s.Close())
	require.Error(t, s.Ping(context.Background()), "a closed store cannot be ready")
}

// Stored timestamps must sort chronologically as TEXT; RFC3339Nano would put
// ".1Z" after ".12Z".
func TestLatestReadyRunByActorSubMillisecondOrder(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	base := time.Now().UTC().Truncate(time.Second)
	older := mkRun("run-ts-older", "claimed")
	older.ActorName = "actor-ts"
	older.UpdatedAt = base.Add(100 * time.Millisecond)
	newer := mkRun("run-ts-newer", "claimed")
	newer.ActorName = "actor-ts"
	newer.UpdatedAt = base.Add(120 * time.Millisecond)
	require.NoError(t, s.CreateRun(ctx, older))
	require.NoError(t, s.CreateRun(ctx, newer))

	got, ok, err := s.LatestReadyRunByActor(ctx, "actor-ts")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "run-ts-newer", got.ID)
}

func TestMalformedTimestampReturnsError(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-corrupt", "claimed")))

	valid := timeStr(time.Now())
	for _, tc := range []struct{ deadline, updatedAt, want string }{
		{"not-a-timestamp", valid, "journal: parse deadline"},
		{"2026-01-02T03:04:05Z", valid, "journal: parse deadline"},
		{valid, "garbage", "journal: parse updated_at"},
	} {
		_, err := s.db.Exec(`UPDATE runs SET deadline=?, updated_at=? WHERE id='run-corrupt'`, tc.deadline, tc.updatedAt)
		require.NoError(t, err)
		_, err = s.Run(ctx, "run-corrupt")
		require.ErrorContains(t, err, tc.want)
		_, err = s.RunsByStatus(ctx, "claimed")
		require.ErrorContains(t, err, tc.want)
	}
}
