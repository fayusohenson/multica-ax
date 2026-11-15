package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// TTLReaper periodically deletes actors whose activity is older than the
// configured TTL, together with their journal activity rows. Actors with an
// in-flight run are never deleted, even when their activity record is stale:
// the run still needs its workspace. A cancelled run is not in flight — its
// actor is only kept alive by activity, so it stays eligible for reaping. The
// first sweep runs immediately so a restart reaps promptly instead of waiting a
// full interval.
//
// The reaper is started in its own goroutine; sweep errors are logged (the
// next tick retries) because swallowing them hides a broken reaper.
func (o *Orchestrator) TTLReaper(ctx context.Context) {
	interval := o.ttlInterval
	if interval <= 0 {
		interval = defaultTTLInterval
	}
	ticker := time.NewTicker(interval)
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
	if err := o.reapStaleActors(ctx); err != nil && ctx.Err() == nil {
		o.logger.Error("actor TTL sweep failed", "error", err)
	}
}

// reapStaleActors runs one TTL sweep and returns the query failures (and any
// per-actor delete failure) joined. Deletion is best-effort per actor; the
// activity row is only removed when the actor is gone (or already absent), so a
// failed delete is retried by the next sweep.
func (o *Orchestrator) reapStaleActors(ctx context.Context) error {
	ttl := o.Cfg.Substrate.ActorTTL
	if ttl <= 0 {
		return nil
	}

	// Fetch the in-flight set first: if it cannot be read, skip the sweep
	// rather than risk deleting an actor whose run is still executing.
	runs, err := o.Store.RunsByStatus(ctx,
		statusClaimed, statusSubmitting, statusStreaming, statusFinalizing)
	if err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: in-flight runs: %w", err)
	}
	active := make(map[string]bool, len(runs))
	for i := range runs {
		if runs[i].ActorName != "" {
			active[runs[i].ActorName] = true
		}
	}

	stale, err := o.Store.StaleActors(ctx, time.Now().UTC().Add(-ttl))
	if err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: stale actors: %w", err)
	}

	var errs []error
	for _, name := range stale {
		if name == "" || active[name] {
			continue
		}
		if err := o.Substrate.DeleteActor(ctx, name); err != nil && !errors.Is(err, substrate.ErrNotFound) {
			errs = append(errs, fmt.Errorf("orchestrator: TTL sweep: delete actor %q: %w", name, err))
			continue
		}
		if err := o.Store.DeleteActorActivity(ctx, name); err != nil {
			errs = append(errs, fmt.Errorf("orchestrator: TTL sweep: forget actor %q: %w", name, err))
		}
		// The actor is gone; its per-actor token Secret would accumulate.
		o.deleteTaskTokenSecret(ctx, name)
	}
	return errors.Join(errs...)
}
