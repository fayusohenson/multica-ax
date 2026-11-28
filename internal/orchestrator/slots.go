package orchestrator

import (
	"context"
	"sync"
)

// slots bounds concurrent runs. Recovered runs take a slot without waiting
// (force), so recovery above the limit cannot stall startup; new claims then
// wait until the in-flight count drops below the limit.
type slots struct {
	mu    sync.Mutex
	limit int
	used  int
	// freed is closed and replaced on every release.
	freed chan struct{}
}

func newSlots(limit int) *slots {
	return &slots{limit: limit, freed: make(chan struct{})}
}

// acquire waits for a free slot and returns its release func.
func (s *slots) acquire(ctx context.Context) (func(), error) {
	for {
		s.mu.Lock()
		if s.used < s.limit {
			s.used++
			s.mu.Unlock()
			return s.releaseFunc(), nil
		}
		freed := s.freed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-freed:
		}
	}
}

// force takes a slot even when none is free.
func (s *slots) force() func() {
	s.mu.Lock()
	s.used++
	s.mu.Unlock()
	return s.releaseFunc()
}

func (s *slots) releaseFunc() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			s.used--
			close(s.freed)
			s.freed = make(chan struct{})
			s.mu.Unlock()
		})
	}
}

func (s *slots) inUse() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used
}
