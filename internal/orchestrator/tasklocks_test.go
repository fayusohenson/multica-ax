package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A waiter parked on a held task acquires it once released, and holds it
// exclusively; other tasks are never blocked.
func TestTaskLocksHandOffToWaiter(t *testing.T) {
	var a taskLocks
	ctx := context.Background()

	unlock, err := a.lock(ctx, "task-1")
	require.NoError(t, err)
	other, ok := a.tryLock("task-2")
	require.True(t, ok)
	other()

	acquired := make(chan func())
	go func() {
		waitUnlock, werr := a.lock(ctx, "task-1")
		if werr == nil {
			acquired <- waitUnlock
		}
	}()
	require.Never(t, func() bool { return len(acquired) > 0 }, 50*time.Millisecond, time.Millisecond)
	unlock()

	var waitUnlock func()
	select {
	case waitUnlock = <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal("the waiter never acquired the released task")
	}
	_, ok = a.tryLock("task-1")
	require.False(t, ok, "the waiter holds the task exclusively")
	waitUnlock()
	release, ok := a.tryLock("task-1")
	require.True(t, ok)
	release()
}

// A waiter that gives up neither takes the task nor frees it from under its
// holder.
func TestTaskLocksGiveUpKeepsHolder(t *testing.T) {
	var a taskLocks
	ctx := context.Background()

	held, err := a.lock(ctx, "task-3")
	require.NoError(t, err)
	deadCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = a.lock(deadCtx, "task-3")
	require.ErrorIs(t, err, context.Canceled)
	_, ok := a.tryLock("task-3")
	require.False(t, ok, "the holder keeps the task after the give-up")
	held()
	release, ok := a.tryLock("task-3")
	require.True(t, ok)
	release()
}
