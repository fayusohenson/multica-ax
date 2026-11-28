package journal

import (
	"context"
	"database/sql"
	"os"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// The Store contract, run against SQLite always and against PostgreSQL when
// JOURNAL_POSTGRES_TEST_URL is set.

func TestSQLiteStore(t *testing.T) {
	testStore(t, func(t *testing.T) Store { return newTestStore(t) })
}

func TestPostgresStore(t *testing.T) {
	url := postgresTestURL(t)
	testStore(t, func(t *testing.T) Store { return newTestPostgresStore(t, url) })
}

func testStore(t *testing.T, open func(t *testing.T) Store) {
	tests := []struct {
		name string
		fn   func(t *testing.T, s Store)
	}{
		{"RunFieldsRoundTrip", testRunFieldsRoundTrip},
		{"CreateRun", testCreateRun},
		{"UpdateRunAtomicOnFnError", testUpdateRunAtomicOnFnError},
		{"RunsByStatus", testRunsByStatus},
		{"LatestReadyRunByActor", testLatestReadyRunByActor},
		{"ActorActivity", testActorActivity},
		{"PruneRuns", testPruneRuns},
		{"ConcurrentUpdateRunSerialize", testConcurrentUpdateRunSerialize},
		{"PingAfterClose", testPingAfterClose},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.fn(t, open(t)) })
	}
}

func mkRun(id string, status RunStatus) Run {
	return Run{
		ID:          id,
		Kind:        "chat",
		WorkspaceID: "ws",
		AgentID:     "agent",
		Profile:     "p",
		Fingerprint: "fp",
		ActorName:   "alice",
		Endpoint:    "anthropic",
		Model:       "claude-sonnet-4-5",
		Vendor:      "anthropic",
		Status:      status,
		Deadline:    time.Now().UTC().Add(time.Hour),
	}
}

// requireAllFieldsSet fails when a Run field is zero, so a new field cannot
// slip past the round-trip test.
func requireAllFieldsSet(t *testing.T, r Run) {
	t.Helper()
	v := reflect.ValueOf(r)
	for i := range v.NumField() {
		require.False(t, v.Field(i).IsZero(), "fixture leaves Run.%s unset", v.Type().Field(i).Name)
	}
}

func testRunFieldsRoundTrip(t *testing.T, s Store) {
	ctx := context.Background()
	// Round(0) drops the monotonic reading, which never round-trips.
	now := time.Now().UTC().Round(0)
	r := Run{
		ID:                "run-1",
		Kind:              "issue",
		WorkspaceID:       "ws",
		AgentID:           "agent",
		Profile:           "p",
		Fingerprint:       "fp",
		ActorName:         "alice",
		Endpoint:          "gw",
		Model:             "gpt-5",
		Vendor:            "gw.example",
		ProviderSessionID: "sess-1",
		IssueRevision:     "rev-1",
		EventCursor:       "7",
		FinalText:         "first line\nsecond line, héllo 🌍 \x00",
		PendingSubmit:     &PendingSubmit{PromptID: "prm-1"},
		Deadline:          now.Add(time.Hour),
		Status:            "claimed",
		UpdatedAt:         now.Add(-time.Hour),
		Usage:             []agentapi.Usage{{Model: "m1", InputTokens: 10, OutputTokens: 5, CacheReadTokens: 2, CacheWriteTokens: 1}},
		TurnCompleted:     true,
		UsageReported:     true,
	}
	requireAllFieldsSet(t, r)
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, r, got)

	want := Run{
		ID:                "run-1",
		Kind:              "chat",
		WorkspaceID:       "ws-2",
		AgentID:           "agent-2",
		Profile:           "p-2",
		Fingerprint:       "fp-2",
		ActorName:         "bob",
		Endpoint:          "gw-2",
		Model:             "m-2",
		Vendor:            "v-2",
		ProviderSessionID: "sess-2",
		IssueRevision:     "rev-2",
		EventCursor:       "9",
		FinalText:         "updated",
		PendingSubmit:     &PendingSubmit{PromptID: "prm-2"},
		Deadline:          now.Add(2 * time.Hour),
		Status:            "submitting",
		Usage:             []agentapi.Usage{{Model: "m2", OutputTokens: 3}},
	}
	require.NoError(t, s.UpdateRun(ctx, "run-1", func(r *Run) error {
		*r = want
		return nil
	}))
	byStatus, err := s.RunsByStatus(ctx, "submitting")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	got = byStatus[0]
	require.WithinDuration(t, time.Now(), got.UpdatedAt, time.Minute, "UpdateRun sets UpdatedAt to now")
	want.UpdatedAt = got.UpdatedAt
	require.Equal(t, want, got)
}

func testCreateRun(t *testing.T, s Store) {
	ctx := context.Background()

	require.NoError(t, s.CreateRun(ctx, mkRun("run-default", "claimed")))
	got, err := s.Run(ctx, "run-default")
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), got.UpdatedAt, time.Minute, "CreateRun defaults UpdatedAt")

	r := mkRun("run-dup", "claimed")
	r.UpdatedAt = time.Now().UTC().Add(-time.Hour).Round(0)
	require.NoError(t, s.CreateRun(ctx, r))
	got, err = s.Run(ctx, "run-dup")
	require.NoError(t, err)
	require.Equal(t, r.UpdatedAt, got.UpdatedAt, "explicit UpdatedAt is preserved")

	r.Status = "done"
	require.Error(t, s.CreateRun(ctx, r), "duplicate id must fail")
	got, err = s.Run(ctx, "run-dup")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status, "original row must be untouched")

	_, err = s.Run(ctx, "missing")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func testUpdateRunAtomicOnFnError(t *testing.T, s Store) {
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-1", "claimed")))

	sentinel := os.ErrPermission
	err := s.UpdateRun(ctx, "run-1", func(r *Run) error {
		r.Status = "submitting"
		r.FinalText = "should not persist"
		r.PendingSubmit = &PendingSubmit{PromptID: "nope"}
		return sentinel
	})
	require.Equal(t, sentinel, err, "must return exactly fn's error")

	got, err := s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status)
	require.Empty(t, got.FinalText)
	require.Nil(t, got.PendingSubmit)

	err = s.UpdateRun(ctx, "missing", func(*Run) error { return nil })
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func runIDs(runs []Run) []string {
	out := make([]string, len(runs))
	for i, r := range runs {
		out[i] = r.ID
	}
	return out
}

func testRunsByStatus(t *testing.T, s Store) {
	ctx := context.Background()

	base := time.Now().UTC().Add(-time.Hour)
	for _, c := range []struct {
		id     string
		status RunStatus
		at     time.Duration
	}{
		{"done-new", "done", 2 * time.Minute},
		{"done-old", "done", 0},
		{"claimed-1", "claimed", time.Minute},
		{"done-tie", "done", 0}, // same timestamp as done-old: id breaks the tie
	} {
		r := mkRun(c.id, c.status)
		r.UpdatedAt = base.Add(c.at)
		require.NoError(t, s.CreateRun(ctx, r))
	}

	done, err := s.RunsByStatus(ctx, "done")
	require.NoError(t, err)
	require.Equal(t, []string{"done-old", "done-tie", "done-new"}, runIDs(done), "ordered by updated_at, then id")

	multi, err := s.RunsByStatus(ctx, "done", "claimed")
	require.NoError(t, err)
	require.Equal(t, []string{"done-old", "done-tie", "claimed-1", "done-new"}, runIDs(multi))

	none, err := s.RunsByStatus(ctx, "failed")
	require.NoError(t, err)
	require.Empty(t, none)

	empty, err := s.RunsByStatus(ctx)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func testLatestReadyRunByActor(t *testing.T, s Store) {
	ctx := context.Background()

	got, ok, err := s.LatestReadyRunByActor(ctx, "nobody")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, Run{}, got)

	// Sub-millisecond steps: stored timestamps must sort chronologically as
	// TEXT, which RFC3339Nano would not (".1Z" sorts after ".12Z").
	base := time.Now().UTC().Truncate(time.Second)
	older := mkRun("run-older", "claimed")
	older.ActorName = "actor-latest"
	older.UpdatedAt = base.Add(100 * time.Millisecond)
	newer := mkRun("run-newer", "done")
	newer.ActorName = "actor-latest"
	newer.UpdatedAt = base.Add(120 * time.Millisecond)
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

func testActorActivity(t *testing.T, s Store) {
	ctx := context.Background()
	now := time.Now().UTC()
	cutoff := now.Add(-7 * 24 * time.Hour)

	all, err := s.Actors(ctx)
	require.NoError(t, err)
	require.Empty(t, all)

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
	all, err = s.Actors(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"edge", "live", "old"}, all)

	require.NoError(t, s.DeleteActorActivity(ctx, "old"))
	require.NoError(t, s.DeleteActorActivity(ctx, "never-there"))
	all, err = s.Actors(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"edge", "live"}, all)
}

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

	left, err := s.RunsByStatus(ctx, "done", "failed", "cancelled", "streaming")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"live-latest", "live-recent", "live-streaming"}, runIDs(left))
	latest, ok, err := s.LatestReadyRunByActor(ctx, "live")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "live-latest", latest.ID)

	n, err = s.PruneRuns(ctx, cutoff)
	require.NoError(t, err)
	require.Zero(t, n, "no statuses prunes nothing")
}

func testConcurrentUpdateRunSerialize(t *testing.T, s Store) {
	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-concurrent", "claimed")))

	const n = 20
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for range n {
		wg.Go(func() {
			errCh <- s.UpdateRun(ctx, "run-concurrent", func(r *Run) error {
				c, _ := strconv.Atoi(r.EventCursor)
				r.EventCursor = strconv.Itoa(c + 1)
				return nil
			})
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err, "no concurrent writer may fail (SQLITE_BUSY)")
	}
	got, err := s.Run(ctx, "run-concurrent")
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(n), got.EventCursor, "every read-modify-write must be serialized")
}

func testPingAfterClose(t *testing.T, s Store) {
	require.NoError(t, s.Ping(context.Background()))
	require.NoError(t, s.Close())
	require.Error(t, s.Ping(context.Background()), "a closed store cannot be ready")
}
