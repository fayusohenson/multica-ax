package agentserver

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

// gitEnv isolates git from the host's configuration.
func gitEnv(t *testing.T) func(dir string, args ...string) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	for k, v := range map[string]string{
		"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
		"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t",
	} {
		t.Setenv(k, v)
	}
	return func(dir string, args ...string) string {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
		return string(out)
	}
}

// newOrigin makes a repository with one committed file.
func newOrigin(t *testing.T, git func(string, ...string) string, path, file string) string {
	t.Helper()
	require.NoError(t, os.MkdirAll(path, 0o700))
	git(path, "init", "-q")
	require.NoError(t, os.WriteFile(filepath.Join(path, file), []byte("hi"), 0o600))
	git(path, "add", file)
	git(path, "commit", "-qm", "init")
	return path
}

// Several repositories are checked out side by side, each at its ref, a rerun
// only fetches, and one failed clone stops the rest. A leading dash in a
// directory name is not taken as an option.
func TestCheckoutMultiRepo(t *testing.T) {
	git := gitEnv(t)
	api := newOrigin(t, git, filepath.Join(t.TempDir(), "api"), "api")
	web := newOrigin(t, git, filepath.Join(t.TempDir(), "web"), "web")
	git(web, "checkout", "-qb", "feature")
	require.NoError(t, os.WriteFile(filepath.Join(web, "feature"), nil, 0o600))
	git(web, "add", "feature")
	git(web, "commit", "-qm", "feature")
	repos := []agentapi.Repo{{URL: api, Dir: "api"}, {URL: web, Ref: "feature", Dir: "-web"}}

	ws := t.TempDir()
	for range 2 {
		for _, repo := range repos {
			notice, err := checkout(t.Context(), filepath.Join(ws, repo.Dir), repo)
			require.NoError(t, err)
			require.Empty(t, notice)
		}
	}
	require.FileExists(t, filepath.Join(ws, "api", "api"))
	require.FileExists(t, filepath.Join(ws, "-web", "feature"))
	require.NoDirExists(t, filepath.Join(ws, ".git"))
	require.Empty(t, git(filepath.Join(ws, "-web"), "status", "--porcelain"))
}

// A clone succeeds in a workdir that already holds files, recovers from an
// attempt that died, and reruns as a fetch, which removes a temporary
// directory a crash left. A failed fetch keeps the checkout with a notice.
// The origin's path holds shell metacharacters, which must reach git verbatim.
func TestCheckoutNonEmptyWorkdir(t *testing.T) {
	git := gitEnv(t)
	origin := newOrigin(t, git, filepath.Join(t.TempDir(), "o$HOME;`false`'q"), "README")
	ws := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(ws, "notes"), nil, 0o600))

	// An attempt that dies after the clone leaves no .git behind.
	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"),
		[]byte("#!/bin/sh\ncase \"$*\" in *reset*) exit 1;; esac\nexec "+realGit+" \"$@\"\n"), 0o700))
	path := os.Getenv("PATH")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+path)
	_, err = checkout(t.Context(), ws, agentapi.Repo{URL: origin})
	require.Error(t, err)
	require.NoDirExists(t, filepath.Join(ws, ".git"))

	t.Setenv("PATH", path)
	for range 2 {
		require.NoError(t, os.MkdirAll(filepath.Join(ws, ".clone.123"), 0o700))
		notice, err := checkout(t.Context(), ws, agentapi.Repo{URL: origin})
		require.NoError(t, err)
		require.Empty(t, notice)
	}
	require.FileExists(t, filepath.Join(ws, "README"))
	require.FileExists(t, filepath.Join(ws, "notes"))
	leftovers, err := filepath.Glob(filepath.Join(ws, ".clone.*"))
	require.NoError(t, err)
	require.Empty(t, leftovers)
	require.NoError(t, os.MkdirAll(filepath.Join(ws, ".clone.keep"), 0o700))
	_, err = checkout(t.Context(), ws, agentapi.Repo{URL: origin})
	require.NoError(t, err)
	require.DirExists(t, filepath.Join(ws, ".clone.keep"), "only the server's own temporary directories are removed")

	require.NoError(t, os.RemoveAll(origin))
	notice, err := checkout(t.Context(), ws, agentapi.Repo{URL: origin})
	require.NoError(t, err)
	require.Contains(t, notice, "could not be fetched")
	require.FileExists(t, filepath.Join(ws, "README"))
}

// The workspace request runs while the session is busy and records its
// outcome: unusable repositories are skipped with a notice, and the first
// failed clone fails it.
func TestWorkspaceRequest(t *testing.T) {
	git := gitEnv(t)
	origins := t.TempDir()
	newOrigin(t, git, filepath.Join(origins, "acme", "api"), "README")
	newOrigin(t, git, filepath.Join(origins, "acme", ".github"), "profile.md")
	// Clones of https://git.example/ come from the local origins.
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "url."+origins+"/.insteadOf")
	t.Setenv("GIT_CONFIG_VALUE_0", "https://git.example/")

	workdir := t.TempDir()
	srv, err := New(blockingHarness{}, Config{Root: t.TempDir(), Workdir: workdir, Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc)
	prepare := func(body string) *agentapi.Workspace {
		t.Helper()
		require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/workspace", body).StatusCode)
		waitIdle(t, hc, id)
		return getSession(t, hc, id).Workspace
	}

	ws := prepare(`{"repos":[{"url":"https://git.example/acme/api","dir":"api"},{"url":"http://git.example/acme/web","dir":"web"},{"url":"https://git.example/acme/x"},` +
		`{"url":"https://git.example/acme/y","dir":".git"},{"url":"https://git.example/acme/.github","dir":".github"}]}`)
	require.Equal(t, agentapi.WorkspaceReady, ws.State, ws.Error)
	require.Len(t, ws.Notices, 3)
	require.Contains(t, ws.Notices[0], "not an https URL")
	require.Contains(t, ws.Notices[1], "no usable directory name")
	require.Contains(t, ws.Notices[2], "no usable directory name")
	require.FileExists(t, filepath.Join(workdir, "api", "README"))
	require.FileExists(t, filepath.Join(workdir, ".github", "profile.md"))

	ws = prepare(`{"repos":[{"url":"https://git.example/acme/missing","dir":"missing"},{"url":"https://git.example/acme/api","dir":"other"}]}`)
	require.Equal(t, agentapi.WorkspaceFailed, ws.State)
	require.Contains(t, ws.Error, "https://git.example/acme/missing")
	require.NoDirExists(t, filepath.Join(workdir, "other"), "preparation stops at the failed clone")

	ws = prepare(`{"repos":[{"url":"https://git.example/acme/api"}]}`)
	require.Equal(t, agentapi.WorkspaceReady, ws.State, ws.Error)
	require.FileExists(t, filepath.Join(workdir, "README"), "a sole repository takes the workdir")
	require.DirExists(t, filepath.Join(workdir, ".git"))
}

// A preparation interrupted by a restart is recorded as failed.
func TestRestartFailsInterruptedWorkspace(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "ses_x")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "session.json"), []byte(`{"id":"ses_x","workdir":"/w","busy":true,"workspace":{"state":"preparing"}}`), 0o600))
	hc := serve(t, blockingHarness{}, root, "secret")
	s := getSession(t, hc, "ses_x")
	require.False(t, s.Busy)
	require.Equal(t, agentapi.WorkspaceFailed, s.Workspace.State)
	require.Nil(t, s.Turn)
	require.Empty(t, eventLog(t, hc, "ses_x"))
}

// An abort stops the preparation and fails it.
func TestAbortCancelsWorkspace(t *testing.T) {
	gitEnv(t)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"), []byte("#!/bin/sh\nexec sleep 60\n"), 0o700))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	srv, err := New(blockingHarness{}, Config{Root: t.TempDir(), Workdir: t.TempDir(), Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/workspace", `{"repos":[{"url":"https://git.example/a"}]}`).StatusCode)
	require.True(t, getSession(t, hc, id).Busy)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/workspace", `{"repos":[]}`).StatusCode, "a repeat while preparing is a no-op")
	require.Equal(t, http.StatusConflict, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/abort", "").StatusCode)
	waitIdle(t, hc, id)
	ws := getSession(t, hc, id).Workspace
	require.Equal(t, agentapi.WorkspaceFailed, ws.State)
	require.Contains(t, ws.Error, "aborted")
}

// The session's skills reach each turn ahead of the image's with a revision
// that follows their files, a delete clears them, and a new session removes
// the superseded one's. The turn's recorded end leaves out Raw.
func TestSessionSkills(t *testing.T) {
	root := t.TempDir()
	var dirs, revisions []string
	h := funcHarness(func(_ context.Context, turn Turn, emit func(agentapi.Event)) (string, error) {
		dirs = turn.SkillDirs
		revisions = append(revisions, turn.SkillsRevision)
		emit(agentapi.Event{Kind: agentapi.EventTurnEnd, Raw: []byte(`{"big":true}`)})
		return "", nil
	})
	srv, err := New(h, Config{Root: root, Workdir: "/w", ImageSkills: "/opt/skills", Password: "secret"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(srv.Shutdown)
	hc := pipenet.Serve(t.Cleanup, srv.Handler(), func(r *http.Request) { r.SetBasicAuth("x", "secret") })
	id := newSession(t, hc)
	skills := filepath.Join(root, id, "skills")

	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/skills/review/SKILL.md", "body").StatusCode)
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/skills/review/refs/a.md", "a").StatusCode)
	for _, path := range []string{".hidden/SKILL.md", "review/..%2F..%2Fescape", "%2E%2E/SKILL.md"} {
		require.GreaterOrEqual(t, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/skills/"+path, "x").StatusCode, 400, path)
	}
	require.FileExists(t, filepath.Join(skills, "review", "refs", "a.md"))

	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p1","text":"x"}`).StatusCode)
	waitIdle(t, hc, id)
	require.Equal(t, []string{skills, "/opt/skills"}, dirs)

	end := getSession(t, hc, id).Turn.End
	require.Equal(t, agentapi.EventTurnEnd, end.Kind)
	require.Nil(t, end.Raw)

	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodDelete, "/v1/sessions/"+id+"/skills", "").StatusCode)
	entries, err := os.ReadDir(skills)
	require.NoError(t, err)
	require.Empty(t, entries)

	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/skills/review/SKILL.md", "body").StatusCode)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p2","text":"x"}`).StatusCode)
	waitIdle(t, hc, id)
	require.Equal(t, http.StatusNoContent, request(t, hc, http.MethodPut, "/v1/sessions/"+id+"/skills/review/SKILL.md", "changed").StatusCode)
	require.Equal(t, http.StatusAccepted, request(t, hc, http.MethodPost, "/v1/sessions/"+id+"/prompt", `{"id":"p3","text":"x"}`).StatusCode)
	waitIdle(t, hc, id)
	require.Len(t, revisions, 3)
	require.NotEqual(t, revisions[0], revisions[1])
	require.NotEqual(t, revisions[1], revisions[2])

	newSession(t, hc)
	require.NoDirExists(t, skills)
}
