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
	defaultWedgedInterval = time.Minute
)

// WedgedRunWatchdog periodically fails nonterminal runs whose deadline passed
// more than the grace period ago, until ctx is cancelled. The failure is
// guarded, so a run that finished meanwhile is never touched.
func (o *Orchestrator) WedgedRunWatchdog(ctx context.Context) {
	ticker := time.NewTicker(o.wedgedInterval)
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
	runs, err := o.store.RunsByStatus(ctx, statusClaimed, statusSubmitting, statusStreaming)
	if err != nil {
		return fmt.Errorf("orchestrator: wedged-run sweep: %w", err)
	}
	var errs []error
	for _, r := range runs {
		if r.Deadline.IsZero() || time.Since(r.Deadline) < o.wedgedGrace {
			continue
		}
		o.logger.Warn("run exceeded its deadline without reaching a terminal state; failing it",
			"run", r.ID, "task", r.TaskID, "deadline", r.Deadline.UTC().Format(time.RFC3339))
		_, err := o.failTerminalRun(ctx, &r, failSpec{
			guarded: true,
			notice: fmt.Sprintf("Multica runtime notice: run %q exceeded its deadline without reaching a terminal state "+
				"and was failed by the bridge's watchdog. It may have been wedged; retry the task.", r.ID),
			noticeKey:  r.ID + ":wedged",
			failReason: fmt.Sprintf("orchestrator: run %q exceeded its deadline and never reached a terminal state", r.ID),
			suspend:    true,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("orchestrator: wedged-run sweep: fail run %q: %w", r.ID, err))
		}
	}
	return errors.Join(errs...)
}
