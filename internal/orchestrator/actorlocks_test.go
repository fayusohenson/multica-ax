package orchestrator

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The lock map tracks only held or awaited tasks, not every entity ever seen.
func TestTaskLocksPruneOnRelease(t *testing.T) {
	var a taskLocks
	ctx := context.Background()

	unlock, err := a.lock(ctx, "task-1")
	require.NoError(t, err)
	require.Len(t, a.locks, 1)
	unlock()
	require.Empty(t, a.locks)

	// A parked waiter pins the entry until it acquires and releases.
	unlock, err = a.lock(ctx, "task-2")
	require.NoError(t, err)
	acquired := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		waitUnlock, werr := a.lock(ctx, "task-2")
		require.NoError(t, werr)
		close(acquired)
		waitUnlock()
	})
	// Release only once the waiter has parked, so the release must keep the
	// entry.
	require.Eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		l, ok := a.locks["task-2"]
		return ok && l.waiters == 1
	}, 2*time.Second, time.Millisecond)
	unlock()
	<-acquired
	wg.Wait()
	require.Empty(t, a.locks, "the entry dies with its last waiter")
}

// A waiter that gives up must not pin the entry, and a held entry is never
// pruned out from under its holder.
func TestTaskLocksGiveUpDoesNotPinHeldEntry(t *testing.T) {
	var a taskLocks
	ctx := context.Background()

	// With the slot held, only the Done arm is ready for a cancelled waiter.
	held, err := a.lock(ctx, "task-3")
	require.NoError(t, err)
	deadCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = a.lock(deadCtx, "task-3")
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, a.locks, 1, "the held entry survives the give-up")
	held()
	require.Empty(t, a.locks, "the release after the give-up prunes")
}
