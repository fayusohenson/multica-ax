package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

// SuspendIdleActors suspends every actor that has no in-flight run, as a
// best-effort shutdown step: durable run and actor state remain authoritative,
// so a failure here costs a snapshot, not correctness. The in-flight set is
// read first (never suspend an actor whose run still needs its workspace); a
// failure to read it aborts the step.
//
// Actors already SUSPENDED (or gone) are skipped. An ActorState failure is
// recorded and joined, but the actor is still suspended best-effort: not being
// able to confirm it is asleep is no reason to leave it running. A
// substrate.ErrNotFound from SuspendActor is likewise tolerated (it disappeared
// concurrently and is already as idle as it gets).
//
// The journal has no list-all-actors query, so the activity table is read with
// a future cutoff: every actor with a recorded activity row qualifies, and the
// in-flight filter removes the busy ones.
func (o *Orchestrator) SuspendIdleActors(ctx context.Context) error {
	runs, err := o.Store.RunsByStatus(ctx,
		statusClaimed, statusSubmitting, statusStreaming, statusFinalizing)
	if err != nil {
		return fmt.Errorf("orchestrator: suspend idle actors: in-flight runs: %w", err)
	}
	active := make(map[string]bool, len(runs))
	for i := range runs {
		if runs[i].ActorName != "" {
			active[runs[i].ActorName] = true
		}
	}

	actors, err := o.Store.StaleActors(ctx, time.Now().UTC().Add(time.Hour))
	if err != nil {
		return fmt.Errorf("orchestrator: suspend idle actors: list actors: %w", err)
	}

	var errs []error
	for _, name := range actors {
		if name == "" || active[name] {
			continue
		}
		st, err := o.Substrate.ActorState(ctx, name)
		if err != nil {
			errs = append(errs, fmt.Errorf("orchestrator: suspend idle actor %q: state: %w", name, err))
		} else if st.State == actorSuspended || st.State == substrate.StateNotFound {
			continue
		}
		if err := o.Substrate.SuspendActor(ctx, name, false); err != nil && !errors.Is(err, substrate.ErrNotFound) {
			errs = append(errs, fmt.Errorf("orchestrator: suspend idle actor %q: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
