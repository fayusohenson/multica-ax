package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// TTLReaper deletes tasks whose activity is older than the configured TTL,
// sweeping immediately and then every interval until ctx is cancelled. A task
// with an in-flight run is never deleted; a cancelled run does not count as
// in flight.
func (o *Orchestrator) TTLReaper(ctx context.Context) {
	ticker := time.NewTicker(o.ttlInterval)
	defer ticker.Stop()

	o.sweepOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.sweepOnce(ctx)
		}
	}
}

func (o *Orchestrator) sweepOnce(ctx context.Context) {
	if err := o.reapStaleTasks(ctx); err != nil && ctx.Err() == nil {
		o.logger.Error("task TTL sweep failed", "error", err)
	}
}

// reapStaleTasks runs one TTL sweep. A task's activity row is removed only
// after the task is deleted, so a failed delete is retried by the next sweep.
func (o *Orchestrator) reapStaleTasks(ctx context.Context) error {
	ttl := o.cfg.AX.TaskTTL
	if ttl <= 0 {
		return nil
	}
	// Without the in-flight set the sweep could delete a running task.
	active, err := o.activeTasks(ctx)
	if err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: in-flight runs: %w", err)
	}
	cutoff := time.Now().UTC().Add(-ttl)
	stale, err := o.store.StaleActors(ctx, cutoff)
	if err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: stale actors: %w", err)
	}

	var errs []error
	for _, name := range stale {
		if name == "" || active[name] {
			continue
		}
		if err := o.reapTask(ctx, name); err != nil {
			errs = append(errs, err)
		}
	}
	o.pruneRuns(ctx, cutoff)
	return errors.Join(errs...)
}

// pruneRuns best-effort deletes terminal runs older than cutoff; the journal
// keeps each live task's latest ready run, which resuming it needs.
func (o *Orchestrator) pruneRuns(ctx context.Context, cutoff time.Time) {
	n, err := o.store.PruneRuns(ctx, cutoff, statusDone, statusFailed, statusCancelled)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			o.logger.Warn("prune journal runs failed", "error", err)
		}
	case n > 0:
		o.logger.Info("pruned journal runs", "count", n)
	}
}

// reapTask deletes one stale task under its task lock, so a run that has
// claimed the task but not yet journaled itself is never swept from under it.
func (o *Orchestrator) reapTask(ctx context.Context, name string) error {
	unlock, ok := o.taskLocks.tryLock(name)
	if !ok {
		return nil
	}
	defer unlock()
	if err := o.deleteTaskAndGateway(ctx, name); err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: delete task %q: %w", name, err)
	}
	if err := o.store.DeleteActorActivity(ctx, name); err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: forget task %q: %w", name, err)
	}
	o.deleteTaskTokenSecret(ctx, name)
	return nil
}
