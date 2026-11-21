package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
)

// SuspendIdleTasks suspends every known task without an in-flight run, as a
// best-effort shutdown step: durable state stays authoritative, so a failure
// costs a snapshot, not correctness. Suspending a suspended task is a no-op
// and a task that vanished concurrently is skipped.
func (o *Orchestrator) SuspendIdleTasks(ctx context.Context) error {
	active, err := o.activeTasks(ctx)
	if err != nil {
		return fmt.Errorf("orchestrator: suspend idle tasks: in-flight runs: %w", err)
	}
	// The journal has no list-all query; a future cutoff returns every task
	// with an activity row.
	tasks, err := o.store.StaleActors(ctx, time.Now().UTC().Add(time.Hour))
	if err != nil {
		return fmt.Errorf("orchestrator: suspend idle tasks: list tasks: %w", err)
	}

	var errs []error
	for _, name := range tasks {
		if name == "" || active[name] {
			continue
		}
		if _, err := o.ax.SuspendTask(ctx, o.axAtespace(), name); err != nil && !errors.Is(err, ax.ErrNotFound) {
			errs = append(errs, fmt.Errorf("orchestrator: suspend idle task %q: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// activeTasks returns the names of tasks that have an in-flight run.
func (o *Orchestrator) activeTasks(ctx context.Context) (map[string]bool, error) {
	runs, err := o.store.RunsByStatus(ctx, statusClaimed, statusSubmitting, statusStreaming, statusFinalizing)
	if err != nil {
		return nil, err
	}
	active := make(map[string]bool, len(runs))
	for _, r := range runs {
		if r.ActorName != "" {
			active[r.ActorName] = true
		}
	}
	return active, nil
}
