package orchestrator

import (
	"context"
	"sync"
)

// taskLocks is a keyed lock set serializing runs per task name, so runs that
// map to one entity-named task never share a provider session. Acquisition
// honors the waiter's context, and an entry is pruned once it is neither held
// nor awaited.
type taskLocks struct {
	mu    sync.Mutex
	locks map[string]*taskLock
}

// taskLock is one task's slot. waiters is updated under taskLocks.mu before
// parking, so release prunes the entry only when nobody can still reference it.
type taskLock struct {
	ch      chan struct{}
	waiters int
}

// lock waits for name's slot or for ctx to expire and returns the unlock func.
func (a *taskLocks) lock(ctx context.Context, name string) (func(), error) {
	a.mu.Lock()
	if a.locks == nil {
		a.locks = make(map[string]*taskLock)
	}
	l, ok := a.locks[name]
	if !ok {
		l = &taskLock{ch: make(chan struct{}, 1)}
		a.locks[name] = l
	}
	l.waiters++
	a.mu.Unlock()

	select {
	case l.ch <- struct{}{}:
		a.mu.Lock()
		l.waiters--
		a.mu.Unlock()
		return func() { a.release(name, l) }, nil
	case <-ctx.Done():
		a.mu.Lock()
		l.waiters--
		if l.waiters == 0 && len(l.ch) == 0 {
			delete(a.locks, name)
		}
		a.mu.Unlock()
		return nil, ctx.Err()
	}
}

// tryLock takes name's slot only if it is free and returns the unlock func.
func (a *taskLocks) tryLock(name string) (func(), bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.locks == nil {
		a.locks = make(map[string]*taskLock)
	}
	l, ok := a.locks[name]
	if !ok {
		l = &taskLock{ch: make(chan struct{}, 1)}
		a.locks[name] = l
	}
	select {
	case l.ch <- struct{}{}:
		return func() { a.release(name, l) }, true
	default:
		return nil, false
	}
}

func (a *taskLocks) release(name string, l *taskLock) {
	a.mu.Lock()
	defer a.mu.Unlock()
	<-l.ch
	if l.waiters == 0 {
		delete(a.locks, name)
	}
}
