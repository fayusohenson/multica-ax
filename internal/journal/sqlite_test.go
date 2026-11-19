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

	"github.com/fayusohenson/multica-substrate/internal/config"
)

func newTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")
	s, err := NewSQLite(path)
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

// URI-reserved chars (? # % space) must not truncate the path at the first '?'.
func TestSQLitePathWithURIReservedCharacters(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal ?#%db.db")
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

// CreateRun must sanitize the payload itself so no caller can persist
// credential-bearing JSON (SECURITY.md: the journal sanitizes payloads).
func TestCreateRunSanitizesPayload(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-sanitize", "claimed")
	r.Payload = json.RawMessage(`{"note":"keep","github_token":"leak"}`)
	require.NoError(t, s.CreateRun(ctx, r))
	got, err := s.Run(ctx, "run-sanitize")
	require.NoError(t, err)
	require.Contains(t, string(got.Payload), "keep")
	require.NotContains(t, string(got.Payload), "leak")
}

func TestCreateUpdateRun(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-1", "claimed")
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status)
	require.NotZero(t, got.UpdatedAt)
	before := got.UpdatedAt

	time.Sleep(time.Millisecond)
	var pending *PendingSubmit
	err = s.UpdateRun(ctx, "run-1", func(r *Run) error {
		r.Status = "submitting"
		r.PendingSubmit = &PendingSubmit{
			PendingID:     "pending-1",
			ProviderMsgID: "",
			Text:          "hello",
			SentAt:        time.Now().UTC(),
		}
		pending = r.PendingSubmit
		return nil
	})
	require.NoError(t, err)

	got, err = s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("submitting"), got.Status)
	require.NotNil(t, got.PendingSubmit)
	require.Equal(t, pending.PendingID, got.PendingSubmit.PendingID)
	require.Equal(t, pending.Text, got.PendingSubmit.Text)
	require.True(t, got.UpdatedAt.After(before), "UpdatedAt should be bumped on update")
}

func TestRunProviderSessionIDRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-ps", "claimed")
	r.ProviderSessionID = "sess-1"
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-ps")
	require.NoError(t, err)
	require.Equal(t, "sess-1", got.ProviderSessionID)

	require.NoError(t, s.UpdateRun(ctx, "run-ps", func(r *Run) error {
		r.ProviderSessionID = "sess-2"
		return nil
	}))
	got, err = s.Run(ctx, "run-ps")
	require.NoError(t, err)
	require.Equal(t, "sess-2", got.ProviderSessionID)

	byStatus, err := s.RunsByStatus(ctx, "claimed")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	require.Equal(t, "sess-2", byStatus[0].ProviderSessionID)
}

// Guards the single-source column list against drift.
func TestRunStatementsCoverAllColumns(t *testing.T) {
	for _, stmt := range []string{
		insertRunStmt, updateRunStmt, selectRunStmt, latestRunByActorStmt,
		pgInsertRunStmt, pgUpdateRunStmt, pgSelectRunStmt, pgSelectRunForUpdateStmt, pgLatestRunByActorStmt,
	} {
		for _, col := range runColumns {
			require.Contains(t, stmt, col, "statement %q missing column %q", stmt, col)
		}
	}
	for _, def := range runColumnDefs {
		require.Contains(t, schema, def.name)
		require.Contains(t, postgresSchema, def.name)
	}
}

func TestPendingSubmitProviderMsgIDRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-pm", "submitting")
	r.PendingSubmit = &PendingSubmit{
		PendingID:     "01J00000000000000000000000",
		ProviderMsgID: "prov-msg-1",
		Text:          "do the work",
		SentAt:        time.Now().UTC(),
	}
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-pm")
	require.NoError(t, err)
	require.NotNil(t, got.PendingSubmit)
	require.Equal(t, "prov-msg-1", got.PendingSubmit.ProviderMsgID)

	require.NoError(t, s.UpdateRun(ctx, "run-pm", func(r *Run) error {
		r.PendingSubmit.ProviderMsgID = "prov-msg-2"
		return nil
	}))
	got, err = s.Run(ctx, "run-pm")
	require.NoError(t, err)
	require.Equal(t, "prov-msg-2", got.PendingSubmit.ProviderMsgID)
}

func TestRunBootstrapDoneRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-bd", "claimed")
	r.ActorName = "actor-bd"
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-bd")
	require.NoError(t, err)
	require.False(t, got.BootstrapDone)

	require.NoError(t, s.UpdateRun(ctx, "run-bd", func(r *Run) error {
		r.BootstrapDone = true
		return nil
	}))
	got, err = s.Run(ctx, "run-bd")
	require.NoError(t, err)
	require.True(t, got.BootstrapDone)

	byStatus, err := s.RunsByStatus(ctx, "claimed")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	require.True(t, byStatus[0].BootstrapDone)
}

func TestRunFinalTextRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-ft", "finalizing")
	r.EventCursor = "9"
	r.FinalText = "first line\nsecond line"
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-ft")
	require.NoError(t, err)
	require.Equal(t, "9", got.EventCursor)
	require.Equal(t, "first line\nsecond line", got.FinalText)

	require.NoError(t, s.UpdateRun(ctx, "run-ft", func(r *Run) error {
		r.FinalText = "updated"
		return nil
	}))
	got, err = s.Run(ctx, "run-ft")
	require.NoError(t, err)
	require.Equal(t, "updated", got.FinalText)

	byStatus, err := s.RunsByStatus(ctx, "finalizing")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	require.Equal(t, "updated", byStatus[0].FinalText)
	require.Equal(t, "9", byStatus[0].EventCursor)
}

func TestLatestRunByActor(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	got, ok, err := s.LatestRunByActor(ctx, "nobody")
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
	require.NoError(t, s.CreateRun(ctx, other))
	require.NoError(t, s.CreateRun(ctx, older))
	require.NoError(t, s.CreateRun(ctx, newer))

	got, ok, err = s.LatestRunByActor(ctx, "actor-latest")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "run-newer", got.ID)
	require.Equal(t, RunStatus("done"), got.Status)
}

// On a fresh database the ALTER is a harmless duplicate-column no-op.
func TestMigrateAddsProviderSessionID(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")

	db, err := sql.Open("sqlite", "file:"+path)
	require.NoError(t, err)
	_, err = db.Exec(`
CREATE TABLE runs (
  id TEXT PRIMARY KEY, task_id TEXT NOT NULL, kind TEXT NOT NULL,
  workspace_id TEXT NOT NULL, agent_id TEXT NOT NULL, profile TEXT NOT NULL,
  fingerprint TEXT NOT NULL, actor_name TEXT NOT NULL,
  issue_revision TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
  event_cursor TEXT NOT NULL DEFAULT '', pending_submit TEXT NOT NULL DEFAULT '',
  payload BLOB NOT NULL, deadline TEXT NOT NULL, updated_at TEXT NOT NULL)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	s, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	ctx := context.Background()
	require.NoError(t, s.CreateRun(ctx, mkRun("run-old", "claimed")))
	got, err := s.Run(ctx, "run-old")
	require.NoError(t, err)
	require.Equal(t, "", got.ProviderSessionID)
	require.False(t, got.BootstrapDone)
	require.Equal(t, RunStatus("claimed"), got.Status)
}

func TestMigrateAddsBootstrapDone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")

	db, err := sql.Open("sqlite", "file:"+path)
	require.NoError(t, err)
	_, err = db.Exec(`
CREATE TABLE runs (
  id TEXT PRIMARY KEY, task_id TEXT NOT NULL, kind TEXT NOT NULL,
  workspace_id TEXT NOT NULL, agent_id TEXT NOT NULL, profile TEXT NOT NULL,
  fingerprint TEXT NOT NULL, actor_name TEXT NOT NULL,
  provider_session_id TEXT NOT NULL DEFAULT '',
  issue_revision TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
  event_cursor TEXT NOT NULL DEFAULT '', pending_submit TEXT NOT NULL DEFAULT '',
  payload BLOB NOT NULL, deadline TEXT NOT NULL, updated_at TEXT NOT NULL)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	s, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	ctx := context.Background()
	r := mkRun("run-migrate-bd", "claimed")
	r.BootstrapDone = true
	require.NoError(t, s.CreateRun(ctx, r))
	got, err := s.Run(ctx, "run-migrate-bd")
	require.NoError(t, err)
	require.True(t, got.BootstrapDone)
}

// TestMigrateAddsFinalText simulates a database that already has
// provider_session_id and bootstrap_done but predates final_text.
func TestMigrateAddsFinalText(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")

	db, err := sql.Open("sqlite", "file:"+path)
	require.NoError(t, err)
	_, err = db.Exec(`
CREATE TABLE runs (
  id TEXT PRIMARY KEY, task_id TEXT NOT NULL, kind TEXT NOT NULL,
  workspace_id TEXT NOT NULL, agent_id TEXT NOT NULL, profile TEXT NOT NULL,
  fingerprint TEXT NOT NULL, actor_name TEXT NOT NULL,
  provider_session_id TEXT NOT NULL DEFAULT '',
  bootstrap_done INTEGER NOT NULL DEFAULT 0,
  issue_revision TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
  event_cursor TEXT NOT NULL DEFAULT '', pending_submit TEXT NOT NULL DEFAULT '',
  payload BLOB NOT NULL, deadline TEXT NOT NULL, updated_at TEXT NOT NULL)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	s, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	ctx := context.Background()
	r := mkRun("run-migrate-ft", "finalizing")
	r.FinalText = "persisted after migration"
	require.NoError(t, s.CreateRun(ctx, r))
	got, err := s.Run(ctx, "run-migrate-ft")
	require.NoError(t, err)
	require.Equal(t, "persisted after migration", got.FinalText)
}

func TestRunCrashRetriesRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-cr", "streaming")
	r.CrashRetries = 1
	require.NoError(t, s.CreateRun(ctx, r))

	got, err := s.Run(ctx, "run-cr")
	require.NoError(t, err)
	require.Equal(t, 1, got.CrashRetries)

	require.NoError(t, s.UpdateRun(ctx, "run-cr", func(r *Run) error {
		r.CrashRetries++
		return nil
	}))
	got, err = s.Run(ctx, "run-cr")
	require.NoError(t, err)
	require.Equal(t, 2, got.CrashRetries)

	byStatus, err := s.RunsByStatus(ctx, "streaming")
	require.NoError(t, err)
	require.Len(t, byStatus, 1)
	require.Equal(t, 2, byStatus[0].CrashRetries)
}

// TestMigrateAddsCrashRetries simulates a database that predates the
// crash_retries column and verifies the additive migration preserves data.
func TestMigrateAddsCrashRetries(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")

	db, err := sql.Open("sqlite", "file:"+path)
	require.NoError(t, err)
	_, err = db.Exec(`
CREATE TABLE runs (
  id TEXT PRIMARY KEY, task_id TEXT NOT NULL, kind TEXT NOT NULL,
  workspace_id TEXT NOT NULL, agent_id TEXT NOT NULL, profile TEXT NOT NULL,
  fingerprint TEXT NOT NULL, actor_name TEXT NOT NULL,
  provider_session_id TEXT NOT NULL DEFAULT '',
  bootstrap_done INTEGER NOT NULL DEFAULT 0,
  issue_revision TEXT NOT NULL DEFAULT '', status TEXT NOT NULL,
  event_cursor TEXT NOT NULL DEFAULT '', final_text TEXT NOT NULL DEFAULT '',
  pending_submit TEXT NOT NULL DEFAULT '',
  payload BLOB NOT NULL, deadline TEXT NOT NULL, updated_at TEXT NOT NULL)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	s, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	ctx := context.Background()
	r := mkRun("run-migrate-cr", "streaming")
	require.NoError(t, s.CreateRun(ctx, r))
	got, err := s.Run(ctx, "run-migrate-cr")
	require.NoError(t, err)
	require.Zero(t, got.CrashRetries)

	require.NoError(t, s.UpdateRun(ctx, "run-migrate-cr", func(r *Run) error {
		r.CrashRetries = 1
		return nil
	}))
	got, err = s.Run(ctx, "run-migrate-cr")
	require.NoError(t, err)
	require.Equal(t, 1, got.CrashRetries)
}

func TestStaleActorsAndDeleteActorActivity(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	require.NoError(t, s.TouchActor(ctx, "old", now.Add(-8*24*time.Hour)))
	require.NoError(t, s.TouchActor(ctx, "edge", now.Add(-7*24*time.Hour)))
	require.NoError(t, s.TouchActor(ctx, "live", now.Add(-time.Minute)))

	stale, err := s.StaleActors(ctx, now.Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, []string{"old"}, stale, "only actors strictly older than the cutoff are stale")

	require.NoError(t, s.DeleteActorActivity(ctx, "old"))
	stale, err = s.StaleActors(ctx, now.Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.NotContains(t, stale, "old", "deleted activity no longer lists the actor")

	// Deleting an absent row is a no-op.
	require.NoError(t, s.DeleteActorActivity(ctx, "never-there"))
}

func TestUpdateRunAtomicOnFnError(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-1", "claimed")
	require.NoError(t, s.CreateRun(ctx, r))

	sentinel := os.ErrPermission
	err := s.UpdateRun(ctx, "run-1", func(r *Run) error {
		r.Status = "submitting"
		return sentinel
	})
	require.Equal(t, sentinel, err, "must return exactly fn's error")

	got, err := s.Run(ctx, "run-1")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status, "run must be unchanged after fn error")
	require.Nil(t, got.PendingSubmit)

	// Missing run: error, no partial write.
	err = s.UpdateRun(ctx, "missing", func(_ *Run) error { return nil })
	require.Error(t, err)
}

func TestRunMissingReturnsErrNoRows(t *testing.T) {
	s := newTestStore(t)
	_, err := s.Run(context.Background(), "nope")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func TestRunsByStatus(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.CreateRun(ctx, mkRun("claimed-1", "claimed")))
	require.NoError(t, s.CreateRun(ctx, mkRun("done-1", "done")))
	require.NoError(t, s.CreateRun(ctx, mkRun("done-2", "done")))

	done, err := s.RunsByStatus(ctx, "done")
	require.NoError(t, err)
	require.Len(t, done, 2)
	ids := []string{done[0].ID, done[1].ID}
	require.Contains(t, ids, "done-1")
	require.Contains(t, ids, "done-2")

	multi, err := s.RunsByStatus(ctx, "done", "claimed")
	require.NoError(t, err)
	require.Len(t, multi, 3)

	none, err := s.RunsByStatus(ctx, "failed")
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestSanitizePayload(t *testing.T) {
	in := json.RawMessage(`{"a":1,"github_token":"x","nested":{"api_key":"secretval","ok":2}}`)
	out := SanitizePayload(in)
	require.NotContains(t, string(out), `github_token`)
	require.NotContains(t, string(out), `api_key`)
	require.NotContains(t, string(out), `"x"`)
	require.NotContains(t, string(out), `secretval`)
	require.Contains(t, string(out), `"ok":2`)
	require.Contains(t, string(out), `"a":1`)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(out, &decoded))
	_, ok := decoded["nested"].(map[string]any)
	require.True(t, ok)

	// Recursion into arrays.
	inArr := json.RawMessage(`{"items":[{"password":"pw","keep":"v"},{"token":"t"}]}`)
	outArr := SanitizePayload(inArr)
	require.NotContains(t, string(outArr), `password`)
	require.NotContains(t, string(outArr), `"pw"`)
	require.NotContains(t, string(outArr), `"t"`)
	require.Contains(t, string(outArr), `"keep":"v"`)

	// Key variants and case-insensitivity.
	inVar := json.RawMessage(`{"API-KEY":"a","apiKey":"b","credential":"c","accessToken":"d"}`)
	outVar := SanitizePayload(inVar)
	for _, secret := range []string{`"a"`, `"b"`, `"c"`, `"d"`} {
		require.NotContains(t, string(outVar), secret)
	}

	// A clearly safe key must be preserved even when sibling secret keys exist.
	inOK := json.RawMessage(`{"keep":"keep-me","summary":"s"}`)
	require.Contains(t, string(SanitizePayload(inOK)), "keep-me")
	require.Contains(t, string(SanitizePayload(inOK)), `"s"`)

	inBad := json.RawMessage(`{not json`)
	require.Equal(t, `{}`, string(SanitizePayload(inBad)))

	// Secrets in malformed JSON must never be echoed.
	inLeak := json.RawMessage(`{"token":"s3cr3t","keep":1`)
	outLeak := SanitizePayload(inLeak)
	require.Equal(t, `{}`, string(outLeak))
	require.NotContains(t, string(outLeak), "s3cr3t")
}

func TestFileLockRejectsSecondProcess(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")

	s1, err := NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s1.Close() }()

	_, err = NewSQLite(path)
	require.Error(t, err)
	require.ErrorContains(t, err, "locked")
	require.Contains(t, err.Error(), "journal: journal directory is locked by another process")
	// The lock file carries the holder's PID, so the error names who holds
	// the journal (advisory: the flock, not the file, is authoritative).
	holder, readErr := os.ReadFile(path + ".lock")
	require.NoError(t, readErr)
	require.Regexp(t, `^pid \d+$`, strings.TrimSpace(string(holder)))
	require.Contains(t, err.Error(), "(holder pid ")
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

func TestFingerprintChangesOnProfileChange(t *testing.T) {
	p1 := config.Profile{ActorTemplate: "a", Model: "m1"}
	p2 := config.Profile{ActorTemplate: "a", Model: "m2"}

	f1 := Fingerprint("profile", p1, "repo", "branch")
	f2 := Fingerprint("profile", p2, "repo", "branch")
	require.NotEqual(t, f1, f2)

	// Same inputs -> same digest (stability).
	f1b := Fingerprint("profile", p1, "repo", "branch")
	require.Equal(t, f1, f1b)

	// Changing any input changes the digest.
	require.NotEqual(t, f1, Fingerprint("other", p1, "repo", "branch"))
	require.NotEqual(t, f1, Fingerprint("profile", p1, "repo2", "branch"))
	require.NotEqual(t, f1, Fingerprint("profile", p1, "repo", "branch2"))

	// Hex-encoded sha256 (64 hex chars).
	require.Len(t, f1, 64)
	require.False(t, strings.ContainsAny(f1, "ghijklmnopqrstuvwxyz"),
		"fingerprint must be lowercase hex")
}

// A profile differing only in agent_config produces a different fingerprint:
// changing the operator's OpenCode config fragment recreates affected actors
// on their next run. The fragment marshals verbatim (json.RawMessage), so no
// extra wiring is needed — this test pins that.
func TestFingerprintChangesOnAgentConfigChange(t *testing.T) {
	p1 := config.Profile{ActorTemplate: "a", Model: "m"}
	p2 := config.Profile{ActorTemplate: "a", Model: "m", AgentConfig: json.RawMessage(`{"websearch":false}`)}

	require.NotEqual(t, Fingerprint("profile", p1, "repo", "branch"), Fingerprint("profile", p2, "repo", "branch"))
	require.Equal(t,
		Fingerprint("profile", p2, "repo", "branch"),
		Fingerprint("profile", p2, "repo", "branch"),
		"same fragment -> same digest")
}

// Operator MCP declarations are fingerprint inputs too: adding or changing
// mcp_servers / mcp_auth recreates affected actors on their next run.
func TestFingerprintChangesOnOperatorMCPChange(t *testing.T) {
	p1 := config.Profile{ActorTemplate: "a", Model: "m"}
	p2 := config.Profile{ActorTemplate: "a", Model: "m",
		MCPServers: map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/v1"}}}
	p3 := config.Profile{ActorTemplate: "a", Model: "m",
		MCPServers: map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/v1"}},
		MCPAuth:    map[string]config.MCPCredential{"mcp.example.com": {}}}

	base := Fingerprint("profile", p1, "repo", "branch")
	require.NotEqual(t, base, Fingerprint("profile", p2, "repo", "branch"), "adding mcp_servers changes the digest")
	require.NotEqual(t, Fingerprint("profile", p2, "repo", "branch"), Fingerprint("profile", p3, "repo", "branch"), "adding mcp_auth changes the digest")
	require.Equal(t,
		Fingerprint("profile", p3, "repo", "branch"),
		Fingerprint("profile", p3, "repo", "branch"),
		"same declarations -> same digest")
}

func TestConcurrentUpdateRunSerialize(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	const n = 20
	// Create n distinct runs so each UpdateRun targets its own row.
	for i := range n {
		r := mkRun(fmt.Sprintf("run-%02d", i), "claimed")
		require.NoError(t, s.CreateRun(ctx, r))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := range n {
		id := fmt.Sprintf("run-%02d", i)
		wg.Go(func() {
			errCh <- s.UpdateRun(ctx, id, func(r *Run) error {
				r.Status = RunStatus("submitting")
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

func TestTouchActorUpsertsActivity(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// No row: the actor is not listed as stale at any cutoff.
	stale, err := s.StaleActors(ctx, time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	require.NotContains(t, stale, "alice", "an actor with no activity row is invisible to the sweep cutoffs")

	// Touch upserts.
	now := time.Now().UTC()
	require.NoError(t, s.TouchActor(ctx, "alice", now))
	stale, err = s.StaleActors(ctx, now.Add(30*time.Second))
	require.NoError(t, err)
	require.Contains(t, stale, "alice", "the touched actor lists at a cutoff after its activity")

	// A later touch overwrites: the earlier cutoff no longer sees the row.
	later := now.Add(2 * time.Minute)
	require.NoError(t, s.TouchActor(ctx, "alice", later))
	stale, err = s.StaleActors(ctx, now.Add(30*time.Second))
	require.NoError(t, err)
	require.NotContains(t, stale, "alice", "the upsert moved the activity past the earlier cutoff")
	stale, err = s.StaleActors(ctx, later.Add(time.Minute))
	require.NoError(t, err)
	require.Contains(t, stale, "alice", "the overwritten activity lists at the later cutoff")
}

func TestSQLitePing(t *testing.T) {
	s := newTestStore(t)
	require.NoError(t, s.Ping(context.Background()))

	require.NoError(t, s.Close())
	require.Error(t, s.Ping(context.Background()), "a closed store cannot be ready")
}

// Sub-millisecond updated_at differences must order chronologically: under the
// legacy RFC3339Nano format ".1Z" sorted after ".12Z" although it is the
// earlier time, so LatestRunByActor returned the older run.
func TestLatestRunByActorSubMillisecondOrder(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	base := time.Now().UTC().Truncate(time.Second)
	older := mkRun("run-ts-older", "claimed")
	older.ActorName = "actor-ts"
	older.UpdatedAt = base.Add(100 * time.Millisecond) // legacy text: ".1Z"
	newer := mkRun("run-ts-newer", "claimed")
	newer.ActorName = "actor-ts"
	newer.UpdatedAt = base.Add(120 * time.Millisecond) // legacy text: ".12Z"

	// The bug this guards against: the legacy strings sort in the wrong order.
	legacyOlder := older.UpdatedAt.Format(time.RFC3339Nano)
	legacyNewer := newer.UpdatedAt.Format(time.RFC3339Nano)
	require.Greater(t, strings.Compare(legacyOlder, legacyNewer), 0,
		"legacy format must sort the earlier time last, or the test proves nothing")

	require.NoError(t, s.CreateRun(ctx, older))
	require.NoError(t, s.CreateRun(ctx, newer))

	got, ok, err := s.LatestRunByActor(ctx, "actor-ts")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "run-ts-newer", got.ID, "the chronologically newer run wins")
}

// Rows written by the legacy RFC3339Nano format must be rewritten to the
// fixed-width format on open, and must still decode to the same instants.
func TestMigrateRewritesLegacyTimestampFormat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.db")

	// Create the schema with the current store, then simulate a legacy writer
	// by rewriting the stored timestamps in the old trimmed format.
	s, err := NewSQLite(path)
	require.NoError(t, err)
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second).Add(100 * time.Millisecond)
	r := mkRun("run-legacy", "claimed")
	r.UpdatedAt = base
	r.Deadline = base.Add(time.Hour)
	require.NoError(t, s.CreateRun(ctx, r))
	require.NoError(t, s.TouchActor(ctx, "actor-legacy", base))
	require.NoError(t, s.Close())

	db, err := sql.Open("sqlite", "file:"+path)
	require.NoError(t, err)
	legacy := func(ts time.Time) string { return ts.UTC().Format(time.RFC3339Nano) }
	_, err = db.Exec(`UPDATE runs SET deadline=?, updated_at=? WHERE id=?`,
		legacy(r.Deadline), legacy(base), "run-legacy")
	require.NoError(t, err)
	_, err = db.Exec(`UPDATE actor_activity SET last_active=? WHERE actor_name=?`,
		legacy(base), "actor-legacy")
	require.NoError(t, err)
	// The legacy strings really do differ from the fixed-width format.
	require.NotEqual(t, legacy(base), timeStr(base))
	require.NoError(t, db.Close())

	s, err = NewSQLite(path)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()

	var deadlineRaw, updatedRaw, lastActive string
	require.NoError(t, s.db.QueryRow(
		`SELECT deadline, updated_at FROM runs WHERE id='run-legacy'`).
		Scan(&deadlineRaw, &updatedRaw))
	require.Equal(t, timeStr(r.Deadline), deadlineRaw)
	require.Equal(t, timeStr(base), updatedRaw)
	require.NoError(t, s.db.QueryRow(
		`SELECT last_active FROM actor_activity WHERE actor_name='actor-legacy'`).
		Scan(&lastActive))
	require.Equal(t, timeStr(base), lastActive)

	// The migrated rows still decode to the original instants.
	got, err := s.Run(ctx, "run-legacy")
	require.NoError(t, err)
	require.Equal(t, base, got.UpdatedAt)
	require.Equal(t, r.Deadline, got.Deadline)

	// The migrated activity timestamp orders correctly against sweep cutoffs
	// (the legacy format broke lexicographic ordering).
	stale, err := s.StaleActors(ctx, base.Add(time.Minute))
	require.NoError(t, err)
	require.Contains(t, stale, "actor-legacy")
	stale, err = s.StaleActors(ctx, base.Add(-time.Minute))
	require.NoError(t, err)
	require.NotContains(t, stale, "actor-legacy")
}

// A corrupt timestamp in the database must surface as an error, not as a
// silently zeroed field.
func TestMalformedTimestampReturnsError(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.CreateRun(ctx, mkRun("run-corrupt", "claimed")))

	_, err := s.db.Exec(`UPDATE runs SET deadline='not-a-timestamp' WHERE id='run-corrupt'`)
	require.NoError(t, err)

	_, err = s.Run(ctx, "run-corrupt")
	require.ErrorContains(t, err, "journal: parse deadline")

	_, err = s.RunsByStatus(ctx, "claimed")
	require.ErrorContains(t, err, "journal: parse deadline")

	_, err = s.db.Exec(`UPDATE runs SET deadline='', updated_at='garbage' WHERE id='run-corrupt'`)
	require.NoError(t, err)
	_, err = s.Run(ctx, "run-corrupt")
	require.ErrorContains(t, err, "journal: parse updated_at")
}

// UpdateRun must sanitize the payload the same way CreateRun does: a callback
// cannot persist credential-bearing JSON.
func TestUpdateRunSanitizesPayload(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.CreateRun(ctx, mkRun("run-sanitize-update", "claimed")))

	require.NoError(t, s.UpdateRun(ctx, "run-sanitize-update", func(r *Run) error {
		r.Payload = json.RawMessage(`{"note":"keep","github_token":"leak"}`)
		return nil
	}))

	got, err := s.Run(ctx, "run-sanitize-update")
	require.NoError(t, err)
	require.Contains(t, string(got.Payload), "keep")
	require.NotContains(t, string(got.Payload), "leak")
}

// The sqlite mirror of the postgres duplicate-insert assertion: a second
// CreateRun with an existing id must fail, not silently overwrite.
func TestCreateRunDuplicateIDFails(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	r := mkRun("run-dup", "claimed")
	require.NoError(t, s.CreateRun(ctx, r))

	r.Status = "done"
	err := s.CreateRun(ctx, r)
	require.Error(t, err, "duplicate id must fail")

	got, err := s.Run(ctx, "run-dup")
	require.NoError(t, err)
	require.Equal(t, RunStatus("claimed"), got.Status, "original row must be untouched")
}
