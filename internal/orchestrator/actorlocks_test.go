package orchestrator

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The per-actor lock set prunes its map entries: the map must track only
// actors with live or pending runs, not every entity the process has ever
// served.
func TestActorLocksPruneOnRelease(t *testing.T) {
	var a actorLocks
	ctx := context.Background()

	// A released entry with no waiter is dropped.
	unlock, err := a.lock(ctx, "actor-1")
	require.NoError(t, err)
	require.Len(t, a.locks, 1)
	unlock()
	require.Empty(t, a.locks)

	// A parked waiter pins the entry until it acquires and releases.
	unlock, err = a.lock(ctx, "actor-2")
	require.NoError(t, err)
	acquired := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		waitUnlock, werr := a.lock(ctx, "actor-2")
		require.NoError(t, werr)
		close(acquired)
		waitUnlock()
	})
	// Wait until the waiter has parked (its count is visible under the map
	// mutex), so the release below is guaranteed to see it and keep the
	// entry.
	require.Eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		l, ok := a.locks["actor-2"]
		return ok && l.waiters == 1
	}, 2*time.Second, time.Millisecond)
	unlock()
	<-acquired
	wg.Wait()
	require.Empty(t, a.locks, "the entry dies with its last waiter")
}

// A waiter that gives up must not pin the entry, and a held entry is never
// pruned out from under its holder.
func TestActorLocksGiveUpDoesNotPinHeldEntry(t *testing.T) {
	var a actorLocks
	ctx := context.Background()

	// While the holder holds, a waiter with an already-expired context
	// fails deterministically (the slot's buffer is full, so only the Done
	// arm of the select is ready).
	held, err := a.lock(ctx, "actor-3")
	require.NoError(t, err)
	deadCtx, cancel := context.WithCancel(ctx)
	cancel()
	gaveUp := make(chan struct{})
	go func() {
		defer close(gaveUp)
		_, lerr := a.lock(deadCtx, "actor-3")
		require.ErrorIs(t, lerr, context.Canceled)
	}()
	<-gaveUp
	require.Len(t, a.locks, 1, "the held entry survives the give-up")
	held()
	require.Empty(t, a.locks, "the release after the give-up prunes")
}
