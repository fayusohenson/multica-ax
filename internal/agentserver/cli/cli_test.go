package cli

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

func script(t *testing.T, body string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "cli")
	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\n"+body), 0o700))
	return bin
}

func run(ctx context.Context, t *testing.T, bin string, onLine func(string)) error {
	t.Helper()
	return Run(ctx, exec.CommandContext(ctx, bin), func(line []byte) { onLine(string(line)) })
}

func TestRunSplitsLinesAndFlushesTheLast(t *testing.T) {
	bin := script(t, "printf 'one\\n\\n  two  \\nthree'\n")
	var lines []string
	require.NoError(t, run(context.Background(), t, bin, func(l string) { lines = append(lines, l) }))
	require.Equal(t, []string{"one", "two", "three"}, lines, "blank lines are dropped, the unterminated last line is delivered")
}

func TestRunReportsExitWithStderrTail(t *testing.T) {
	bin := script(t, "echo partial\necho 'something broke' >&2\nexit 3\n")
	var lines []string
	err := run(context.Background(), t, bin, func(l string) { lines = append(lines, l) })
	require.ErrorContains(t, err, "cli exited: exit status 3: something broke")
	require.Equal(t, []string{"partial"}, lines)
}

func TestRunStartFailure(t *testing.T) {
	err := run(context.Background(), t, filepath.Join(t.TempDir(), "missing"), func(string) {})
	require.ErrorContains(t, err, "start missing")
}

// A child that outlives the CLI and inherits its stdout must neither hang the
// turn past the grace period nor survive it.
func TestRunDoesNotWaitForGrandchildrenHoldingStdout(t *testing.T) {
	waitDelay = 200 * time.Millisecond
	t.Cleanup(func() { waitDelay = AbortGrace })
	pidFile := filepath.Join(t.TempDir(), "pid")
	bin := script(t, "sleep 30 &\necho $! > "+pidFile+"\necho done\n")

	start := time.Now()
	var lines []string
	require.NoError(t, run(context.Background(), t, bin, func(l string) { lines = append(lines, l) }))
	require.Less(t, time.Since(start), 5*time.Second)
	require.Equal(t, []string{"done"}, lines)

	raw, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return syscall.Kill(pid, 0) != nil
	}, 5*time.Second, 20*time.Millisecond, "the orphaned grandchild is killed with the process group")
}

func TestRunCancelInterruptsTheGroup(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "interrupted")
	bin := script(t, "trap 'touch "+marker+"; exit 130' INT\necho ready\nwhile :; do sleep 0.05; done\n")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := run(ctx, t, bin, func(string) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
	require.FileExists(t, marker)
}

func TestRunRejectsOversizedLine(t *testing.T) {
	w := &lineWriter{fn: func([]byte) { t.Fatal("no complete line was written") }}
	_, err := w.Write(make([]byte, maxLineBytes+1))
	require.ErrorIs(t, err, errLineTooLong)
}

func TestLinkSkills(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "skills")
	perRun, baked := t.TempDir(), t.TempDir()
	for _, dir := range []string{filepath.Join(perRun, "review"), filepath.Join(baked, "review"), filepath.Join(baked, "deploy")} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(baked, "README.md"), nil, 0o600))
	require.NoError(t, os.MkdirAll(dst, 0o755))
	require.NoError(t, os.Symlink(filepath.Join(perRun, "gone"), filepath.Join(dst, "stale")))
	require.NoError(t, os.MkdirAll(filepath.Join(dst, ".system"), 0o755))

	require.NoError(t, LinkSkills(dst, []string{perRun, filepath.Join(t.TempDir(), "missing"), baked}))

	entries, err := os.ReadDir(dst)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.Equal(t, []string{".system", "deploy", "review"}, names, "stale links go, non-links and plain files are not touched")
	target, err := os.Readlink(filepath.Join(dst, "review"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(perRun, "review"), target, "the first directory wins")
}

func TestCompactJSON(t *testing.T) {
	require.Equal(t, `{"a":1}`, CompactJSON([]byte(" {\"a\": 1}\n")))
	require.Equal(t, "not json", CompactJSON([]byte(" not json ")))
	require.Equal(t, "", CompactJSON(nil))
}

// Only a session the CLI no longer has starts over; any other pre-output
// failure keeps the state and is returned.
func TestRunResumableFallsBackOnlyWhenGone(t *testing.T) {
	gone := errors.New("session gone")
	for _, tc := range []struct {
		failure    error
		wantStates []string
	}{
		{gone, []string{"old", ""}},
		{errors.New("network blip"), []string{"old"}},
	} {
		var states []string
		_, err := RunResumable(context.Background(), "old", func(agentapi.Event) {},
			func(err error) bool { return errors.Is(err, gone) },
			func(state string, _ func(agentapi.Event)) (string, error) {
				states = append(states, state)
				if state != "" {
					return state, tc.failure
				}
				return "new", nil
			})
		require.Equal(t, tc.wantStates, states)
		if !errors.Is(tc.failure, gone) {
			require.ErrorIs(t, err, tc.failure)
		} else {
			require.NoError(t, err)
		}
	}
}
