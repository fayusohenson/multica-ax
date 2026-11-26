package orchestrator

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// defaultSupplementPollInterval matches the stock daemon's claim cadence.
const defaultSupplementPollInterval = 5 * time.Second

// supplementAckTimeout bounds a best-effort ack on a detached context.
const supplementAckTimeout = 10 * time.Second

// supplementClaimTimeout bounds one claim, so stopping the poller never
// waits out the transport's header timeout.
const supplementClaimTimeout = 10 * time.Second

// supplementQueue holds one run's claimed but undelivered supplements. The
// harnesses take no mid-turn input, so they are delivered as one extra prompt
// at the next turn boundary.
type supplementQueue struct {
	wake chan struct{}

	mu    sync.Mutex
	items []multicaclient.Supplement
	// unavailable is set once the server answers 404 or 412; the run stops
	// polling for good.
	unavailable bool
}

func (q *supplementQueue) add(s multicaclient.Supplement) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append(q.items, s)
}

// drain empties the queue; a nil queue drains nothing.
func (q *supplementQueue) drain() []multicaclient.Supplement {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	items := q.items
	q.items = nil
	return items
}

func (q *supplementQueue) setUnavailable() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.unavailable = true
}

func (q *supplementQueue) isUnavailable() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.unavailable
}

// registerSupplements creates the task's queue and makes it reachable by
// WakeSupplements until the returned release runs.
func (o *Orchestrator) registerSupplements(taskID string) (*supplementQueue, func()) {
	q := &supplementQueue{wake: make(chan struct{}, 1)}
	o.supplementsMu.Lock()
	if o.supplements == nil {
		o.supplements = make(map[string]*supplementQueue)
	}
	o.supplements[taskID] = q
	o.supplementsMu.Unlock()
	return q, func() {
		o.supplementsMu.Lock()
		defer o.supplementsMu.Unlock()
		if o.supplements[taskID] == q {
			delete(o.supplements, taskID)
		}
	}
}

// WakeSupplements makes the supplement poller of a running task claim now;
// it is a no-op for a task that is not polling.
func (o *Orchestrator) WakeSupplements(taskID string) {
	o.supplementsMu.Lock()
	q := o.supplements[taskID]
	o.supplementsMu.Unlock()
	if q == nil {
		return
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// pollSupplements claims supplements into q while a turn streams: right away,
// then every supplementInterval or on a wake. The returned stop waits out
// an in-flight claim, so nothing claimed is lost at the turn boundary.
func (o *Orchestrator) pollSupplements(ctx context.Context, r *journal.Run, task multicaclient.Task, q *supplementQueue) (stop func()) {
	if q == nil || q.isUnavailable() {
		return func() {}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-q.wake:
			case <-timer.C:
			}
			if !o.claimSupplements(ctx, done, r, task, q) {
				return
			}
			timer.Reset(o.supplementInterval)
		}
	})
	return func() {
		close(done)
		wg.Wait()
	}
}

// claimSupplements claims back to back until none is pending or done closes;
// a nil done never stops it early. It reports false once supplements are
// unavailable for the run.
func (o *Orchestrator) claimSupplements(ctx context.Context, done <-chan struct{}, r *journal.Run, task multicaclient.Task, q *supplementQueue) bool {
	for ctx.Err() == nil {
		cctx, cancel := context.WithTimeout(ctx, supplementClaimTimeout)
		s, err := o.multica.ClaimSupplement(cctx, task)
		cancel()
		switch {
		case multicaclient.IsSupplementsUnavailable(err):
			q.setUnavailable()
			return false
		case err != nil:
			if ctx.Err() == nil {
				o.logger.Warn("claim supplement failed", "run", r.ID, "error", err)
			}
			return true
		case s == nil:
			return true
		}
		q.add(*s)
		select {
		case <-done:
			return true
		default:
		}
	}
	return true
}

// supplementPrompt is the follow-up turn delivering the queued supplements.
func supplementPrompt(batch []multicaclient.Supplement) string {
	parts := make([]string, len(batch))
	for i, s := range batch {
		parts[i] = multicaclient.RenderSupplement(s)
	}
	return strings.Join(parts, "\n\n")
}

// ackSupplements reports each supplement's delivery best-effort on a detached
// context; a 409 means the server already gave up on it.
func (o *Orchestrator) ackSupplements(ctx context.Context, r *journal.Run, task multicaclient.Task, batch []multicaclient.Supplement, delivered bool, reason string) {
	if len(batch) == 0 {
		return
	}
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), supplementAckTimeout)
	defer cancel()
	for _, s := range batch {
		if err := o.multica.AckSupplement(actx, task, s.CommentID, delivered, reason); err != nil && !multicaclient.IsConflict(err) {
			o.logger.Warn("ack supplement failed", "run", r.ID, "comment", s.CommentID, "error", err)
		}
	}
}
