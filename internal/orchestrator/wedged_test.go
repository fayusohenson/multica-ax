package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/journal"
)

// A nonterminal run whose deadline passed beyond the grace is failed by the
// watchdog: journal status, FailTask on a live context, actor suspend.
func TestFailWedgedRuns_FailsRunsPastDeadline(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.wedgedGrace = time.Millisecond

	task := issueTask()
	r := seedRun(t, h, task, "fp", "sess-1")
	require.NoError(t, h.store.UpdateRun(context.Background(), r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Deadline = time.Now().UTC().Add(-time.Hour)
		return nil
	}))

	require.NoError(t, orch.failWedgedRuns(context.Background()))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)

	require.Len(t, h.mc.failed, 1)
	require.Equal(t, task.TaskID, h.mc.failed[0].TaskID)
	require.NoError(t, h.mc.failCtxErr(0), "FailTask must run on a live context")
}

// A run inside its grace, or already terminal, is left alone.
func TestFailWedgedRuns_SparesFreshAndTerminalRuns(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.wedgedGrace = time.Hour // everything is inside the grace

	fresh := seedRun(t, h, issueTask(), "fp", "")
	second := issueTask()
	second.RunID = "run-2"
	second.TaskID = "task-2"
	done := seedRun(t, h, second, "fp", "")
	require.NoError(t, h.store.UpdateRun(context.Background(), done.ID, func(rr *journal.Run) error {
		rr.Status = statusDone
		rr.Deadline = time.Now().UTC().Add(-2 * time.Hour)
		return nil
	}))

	require.NoError(t, orch.failWedgedRuns(context.Background()))

	require.Empty(t, h.mc.failed)
	freshGot, err := h.store.Run(context.Background(), fresh.ID)
	require.NoError(t, err)
	require.Equal(t, statusClaimed, freshGot.Status)
	doneGot, err := h.store.Run(context.Background(), done.ID)
	require.NoError(t, err)
	require.Equal(t, statusDone, doneGot.Status)
}

// The guarded transition never resurrects or double-fails: a run the live
// goroutine finalized between the listing and the write is skipped.
func TestFailWedgedRuns_GuardedAgainstRace(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	orch.wedgedGrace = time.Millisecond

	task := issueTask()
	r := seedRun(t, h, task, "fp", "")
	require.NoError(t, h.store.UpdateRun(context.Background(), r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.Deadline = time.Now().UTC().Add(-time.Hour)
		return nil
	}))

	// A healthy goroutine fails the run right before the sweep's transition.
	require.NoError(t, h.store.UpdateRun(context.Background(), r.ID, func(rr *journal.Run) error {
		rr.Status = statusFailed
		return nil
	}))
	require.NoError(t, orch.failWedgedRuns(context.Background()))

	// One failure total: the sweep added nothing (no second FailTask).
	require.Empty(t, h.mc.failed)
}
