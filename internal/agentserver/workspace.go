package agentserver

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

const maxGitOutput = 2 << 10

func (s *Server) workspace(w http.ResponseWriter, r *http.Request, sess *session) {
	var req agentapi.WorkspaceRequest
	if !decode(w, http.MaxBytesReader(w, r.Body, maxJSONBodyBytes), &req) {
		return
	}
	repos, notices := usableRepos(req.Repos)

	s.mu.Lock()
	defer s.mu.Unlock()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	switch {
	case s.closing:
		http.Error(w, "the agent server is shutting down", http.StatusServiceUnavailable)
		return
	case sess.meta.Busy && sess.meta.Workspace != nil && sess.meta.Workspace.State == agentapi.WorkspacePreparing:
		w.WriteHeader(http.StatusAccepted)
		return
	case sess.meta.Busy:
		http.Error(w, "a turn is running", http.StatusConflict)
		return
	}
	previous := sess.meta
	sess.meta.Busy = true
	sess.meta.Workspace = &agentapi.Workspace{State: agentapi.WorkspacePreparing}
	if err := sess.saveMeta(); err != nil {
		sess.meta = previous
		s.fail(w, "record workspace", err)
		return
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	sess.cancel = cancel
	sess.aborted = false
	sess.notify()
	workdir := sess.meta.Workdir
	s.turns.Go(func() { s.prepareWorkspace(ctx, cancel, sess, workdir, repos, notices) })
	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) prepareWorkspace(ctx context.Context, cancel func(), sess *session, workdir string, repos []agentapi.Repo, notices []string) {
	defer cancel()
	var err error
	for _, repo := range repos {
		var notice string
		if notice, err = checkout(ctx, filepath.Join(workdir, repo.Dir), repo); err != nil {
			err = fmt.Errorf("repository %s: %w", repo.URL, err)
			break
		}
		if notice != "" {
			notices = append(notices, notice)
		}
	}

	sess.mu.Lock()
	defer sess.mu.Unlock()
	ws := agentapi.Workspace{State: agentapi.WorkspaceReady, Notices: notices}
	switch {
	case err == nil:
	case ctx.Err() != nil && sess.aborted:
		ws = agentapi.Workspace{State: agentapi.WorkspaceFailed, Error: "the workspace preparation was aborted"}
	case ctx.Err() != nil:
		ws = agentapi.Workspace{State: agentapi.WorkspaceFailed, Error: "the agent server shut down while preparing the workspace"}
	default:
		ws = agentapi.Workspace{State: agentapi.WorkspaceFailed, Error: err.Error()}
	}
	sess.meta.Workspace = &ws
	sess.meta.Busy = false
	sess.cancel = nil
	if err := sess.saveMeta(); err != nil {
		s.logger.Error("persist session", "session", sess.meta.ID, "error", err)
	}
	sess.notify()
}

// usableRepos skips, with a notice each, a repository whose URL is not plain
// https or that has no directory name: only a sole repository takes the
// workdir itself.
func usableRepos(repos []agentapi.Repo) ([]agentapi.Repo, []string) {
	var kept []agentapi.Repo
	var notices []string
	for _, repo := range repos {
		u, err := url.Parse(repo.URL)
		switch {
		case err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil:
			notices = append(notices, fmt.Sprintf("repository %q was skipped: its URL is not an https URL without credentials", repo.URL))
		case repo.Dir == "" && len(repos) > 1, repo.Dir != "" && !agentapi.IsRepoDir(repo.Dir):
			notices = append(notices, fmt.Sprintf("repository %q was skipped: it has no usable directory name", repo.URL))
		default:
			kept = append(kept, repo)
		}
	}
	return kept, notices
}

// checkout clones repo into dir, or fetches when dir already holds a clone.
// A failed fetch only returns a notice: the existing checkout still works.
// It clones via a temporary directory because git refuses a non-empty
// directory and dir may already hold files. .git moves in last, so its
// presence means the clone completed; a crash can still leave the temporary
// directory behind, which the next checkout removes first.
func checkout(ctx context.Context, dir string, repo agentapi.Repo) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		// os.MkdirTemp appends only digits, so a tracked .clone.<name> survives.
		if suffix, ok := strings.CutPrefix(e.Name(), ".clone."); ok && e.IsDir() && isDigits(suffix) {
			if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
				return "", err
			}
		}
	}
	if info, err := os.Stat(filepath.Join(dir, ".git")); err == nil && info.IsDir() {
		err := git(ctx, dir, "fetch", "-q", "origin")
		if err != nil && ctx.Err() == nil {
			return fmt.Sprintf("repository %q could not be fetched, so its checkout may be stale: %v", repo.URL, err), nil
		}
		return "", err
	}
	tmp, err := os.MkdirTemp(dir, ".clone.")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	args := []string{"clone", "-q", "--no-checkout"}
	if repo.Ref != "" {
		args = append(args, "--branch", repo.Ref)
	}
	if err := git(ctx, dir, append(args, "--", repo.URL, tmp)...); err != nil {
		return "", err
	}
	gitDir := filepath.Join(tmp, ".git")
	if err := git(ctx, dir, "--git-dir="+gitDir, "--work-tree=.", "reset", "-q", "--hard"); err != nil {
		return "", err
	}
	return "", os.Rename(gitDir, filepath.Join(dir, ".git"))
}

// git runs with the server's environment, so the credential placeholders the
// image entrypoint configured globally apply.
func git(ctx context.Context, dir string, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	// The process group also stops the remote helpers git spawns.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return SignalGroup(cmd.Process, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if len(msg) > maxGitOutput {
			msg = "..." + msg[len(msg)-maxGitOutput:]
		}
		return fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, msg)
	}
	return nil
}

func isDigits(s string) bool {
	return s != "" && strings.Trim(s, "0123456789") == ""
}
