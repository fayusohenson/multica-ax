package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	// defaultWedgedRunGrace is how long past its deadline a nonterminal run
	// may linger before the watchdog fails it. A healthy run reaches a
	// terminal state at its deadline; the watchdog only catches a run wedged
	// in an operation its context cannot cancel.
	defaultWedgedRunGrace = 2 * time.Minute
	wedgedInterval        = time.Minute
)

// WedgedRunWatchdog periodically fails nonterminal runs whose deadline passed
// more than the grace period ago, until ctx is cancelled. The failure is
// guarded, so a run that finished meanwhile is never touched.
func (o *Orchestrator) WedgedRunWatchdog(ctx context.Context) {
	ticker := time.NewTicker(wedgedInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := o.failWedgedRuns(ctx); err != nil && ctx.Err() == nil {
				o.logger.Error("wedged-run sweep failed", "error", err)
			}
		}
	}
}

// failWedgedRuns runs one watchdog sweep. Finalizing runs are excluded: their
// outcome is durable and reconciliation completes them.
func (o *Orchestrator) failWedgedRuns(ctx context.Context) error {
	runs, err := o.store.RunsByStatus(ctx, wedgeableStatuses...)
	if err != nil {
		return fmt.Errorf("orchestrator: wedged-run sweep: %w", err)
	}
	var errs []error
	for _, r := range runs {
		if time.Since(r.Deadline) < o.wedgedGrace {
			continue
		}
		o.logger.Warn("run exceeded its deadline without reaching a terminal state; failing it",
			"run", r.ID, "deadline", r.Deadline.UTC().Format(time.RFC3339))
		transitioned, err := o.fail(ctx, &r,
			fmt.Sprintf("Multica runtime notice: run %q exceeded its deadline without reaching a terminal state "+
				"and was failed by the bridge's watchdog. It may have been wedged; retry the task.", r.ID),
			r.ID+":wedged")
		if err != nil {
			errs = append(errs, fmt.Errorf("orchestrator: wedged-run sweep: fail run %q: %w", r.ID, err))
		}
		if transitioned {
			o.reportFailure(ctx, &r, fmt.Sprintf("orchestrator: run %q exceeded its deadline and never reached a terminal state", r.ID))
		}
	}
	return errors.Join(errs...)
}
