package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// defaultWedgedRunGrace is how long past its deadline a nonterminal run may
// linger before the watchdog fails it. Generous on purpose: a healthy run's
// own deadline handling (the stream deadline, finalize, markFailed) moves it
// to a terminal state at the deadline; the watchdog only catches a run
// goroutine wedged in an operation its context cannot cancel, whose surface
// state would otherwise stay "running" forever.
const defaultWedgedRunGrace = 2 * time.Minute

// defaultWedgedInterval is how often the watchdog sweeps the journal.
const defaultWedgedInterval = time.Minute

// WedgedRunWatchdog periodically fails nonterminal runs whose deadline passed
// more than the grace ago. The journal transition is guarded, so a run the
// live goroutine (or reconciliation) already finished is never touched; the
// teardown (error notice, FailTask, actor suspend) reuses the shared
// failTerminalRun path. It runs in its own goroutine; sweep errors are logged
// (the next tick retries).
func (o *Orchestrator) WedgedRunWatchdog(ctx context.Context) {
	interval := o.wedgedInterval
	if interval <= 0 {
		interval = defaultWedgedInterval
	}
	ticker := time.NewTicker(interval)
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

func (o *Orchestrator) wedgedRunGrace() time.Duration {
	if o.wedgedGrace > 0 {
		return o.wedgedGrace
	}
	return defaultWedgedRunGrace
}

// failWedgedRuns runs one watchdog sweep. statusFinalizing is deliberately
// excluded: a durably finalizing run is reconciliation's to complete.
func (o *Orchestrator) failWedgedRuns(ctx context.Context) error {
	runs, err := o.Store.RunsByStatus(ctx, statusClaimed, statusSubmitting, statusStreaming)
	if err != nil {
		return fmt.Errorf("orchestrator: wedged-run sweep: %w", err)
	}
	grace := o.wedgedRunGrace()
	var errs []error
	for i := range runs {
		r := runs[i]
		if r.Deadline.IsZero() || time.Since(r.Deadline) < grace {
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
			suspend:    suspendTouch,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("orchestrator: wedged-run sweep: fail run %q: %w", r.ID, err))
		}
	}
	return errors.Join(errs...)
}
