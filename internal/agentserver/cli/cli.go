// Package cli is what the harnesses that run one CLI process per turn (Claude
// Code, Codex) share: process supervision with line-oriented stdout, the
// resume fallback, skill linking and JSON helpers.
package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

const (
	// AbortGrace is how long a CLI gets to stop after SIGINT, and to release
	// its stdout after exiting, before it is killed.
	AbortGrace     = 10 * time.Second
	maxLineBytes   = 64 << 20
	maxStderrBytes = 4 << 10
)

var (
	errLineTooLong = errors.New("output line exceeds 64 MiB")
	// waitDelay is AbortGrace, shortened by tests.
	waitDelay = AbortGrace
)

// Run starts cmd in its own process group, feeds every non-empty stdout line
// to line as it arrives, and returns once the process has exited.
//
// Cancelling ctx sends SIGINT to the whole group so the CLI can save its
// session; after AbortGrace the process is killed. Whatever the group leaves
// behind is killed when the turn ends, so stray children never pile up in the
// sandbox or hold the next turn's output open. The error is ctx.Err() after a
// cancellation, otherwise the exit error with the tail of stderr; a clean exit
// returns nil even if the CLI never produced a result.
func Run(ctx context.Context, cmd *exec.Cmd, line func([]byte)) error {
	name := filepath.Base(cmd.Path)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return signalGroup(cmd.Process, syscall.SIGINT) }
	cmd.WaitDelay = waitDelay
	stderr := &tailBuffer{limit: maxStderrBytes}
	cmd.Stderr = stderr
	// A Writer rather than StdoutPipe: exec then owns the copy goroutine and
	// Wait both drains everything the process wrote and gives up on a pipe a
	// grandchild still holds once WaitDelay passes.
	stdout := &lineWriter{fn: line}
	cmd.Stdout = stdout

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", name, err)
	}
	waitErr := cmd.Wait()
	_ = signalGroup(cmd.Process, syscall.SIGKILL)
	stdout.flush()
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(waitErr, exec.ErrWaitDelay):
		// The CLI exited cleanly; only a child it left behind kept stdout open.
		return nil
	case errors.Is(waitErr, errLineTooLong):
		return fmt.Errorf("read %s output: %w", name, waitErr)
	case waitErr != nil:
		return fmt.Errorf("%s exited: %w: %s", name, waitErr, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// signalGroup signals every process in p's group. A group that is already
// gone reports os.ErrProcessDone, which exec.Cmd.Cancel tolerates.
func signalGroup(p *os.Process, sig syscall.Signal) error {
	if p == nil {
		return os.ErrProcessDone
	}
	err := syscall.Kill(-p.Pid, sig)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}

// lineWriter splits writes into newline-terminated lines. It is only ever
// written from exec's copy goroutine, so it needs no lock.
type lineWriter struct {
	fn  func([]byte)
	buf []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.emit(w.buf[:i])
		w.buf = w.buf[i+1:]
	}
	if len(w.buf) > maxLineBytes {
		return 0, errLineTooLong
	}
	return len(p), nil
}

// flush delivers a final line that had no newline. Call it after Wait.
func (w *lineWriter) flush() {
	w.emit(w.buf)
	w.buf = nil
}

func (w *lineWriter) emit(line []byte) {
	if line = bytes.TrimSpace(line); len(line) > 0 {
		w.fn(line)
	}
}

// tailBuffer keeps the last limit bytes written to it. Like lineWriter it is
// only written from exec's copy goroutine and read after Wait.
type tailBuffer struct {
	limit int
	buf   []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.limit; over > 0 {
		t.buf = t.buf[over:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return string(t.buf) }

// LinkSkills replaces the symlinks in dst with one per skill directory found
// in dirs; the first directory wins a name collision. Entries that are not
// symlinks belong to the user or the CLI and are left alone.
func LinkSkills(dst string, dirs []string) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(dst)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Type()&os.ModeSymlink != 0 {
			if err := os.Remove(filepath.Join(dst, e.Name())); err != nil {
				return err
			}
		}
	}
	for _, dir := range dirs {
		skills, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		for _, skill := range skills {
			link := filepath.Join(dst, skill.Name())
			if _, err := os.Lstat(link); err == nil || !skill.IsDir() {
				continue
			}
			if err := os.Symlink(filepath.Join(dir, skill.Name()), link); err != nil {
				return err
			}
		}
	}
	return nil
}

// RunResumable runs a turn resuming state and, when that fails before
// emitting anything because the CLI no longer has the session (gone reports
// it), once more as a new session. Otherwise the stale state would fail every
// later turn; any other failure is returned, so a transient one keeps the
// conversation.
func RunResumable(ctx context.Context, state string, emit func(agentapi.Event), gone func(error) bool, run func(state string, emit func(agentapi.Event)) (string, error)) (string, error) {
	emitted := false
	next, err := run(state, func(e agentapi.Event) {
		emitted = true
		emit(e)
	})
	if err == nil || emitted || state == "" || ctx.Err() != nil || !gone(err) {
		return next, err
	}
	slog.Warn("the CLI session is gone; starting a new one", "state", state, "error", err)
	return run("", emit)
}

// CompactJSON renders raw on one line, falling back to the trimmed input when
// it is not valid JSON.
func CompactJSON(raw json.RawMessage) string {
	var buf bytes.Buffer
	if json.Compact(&buf, raw) != nil {
		return strings.TrimSpace(string(raw))
	}
	return buf.String()
}
