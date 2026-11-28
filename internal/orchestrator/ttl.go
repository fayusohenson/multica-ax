package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	v1 "github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// orphanPageSize is ax-server's maximum ListTasks page.
const orphanPageSize = 1000

// TTLReaper deletes tasks whose activity is older than the configured TTL,
// sweeping immediately and then every interval until ctx is cancelled. A task
// with an in-flight run is never deleted; a cancelled run does not count as
// in flight.
func (o *Orchestrator) TTLReaper(ctx context.Context) {
	ticker := time.NewTicker(o.ttlInterval)
	defer ticker.Stop()

	for {
		if err := o.reapStaleTasks(ctx); err != nil && ctx.Err() == nil {
			o.logger.Error("task TTL sweep failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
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
	if err := o.reapOrphanTasks(ctx, cutoff, active); err != nil {
		errs = append(errs, err)
	}
	o.pruneRuns(ctx, cutoff)
	return errors.Join(errs...)
}

// pruneRuns best-effort deletes terminal runs older than cutoff; the journal
// keeps each live task's latest ready run, which resuming it needs.
func (o *Orchestrator) pruneRuns(ctx context.Context, cutoff time.Time) {
	n, err := o.store.PruneRuns(ctx, cutoff, terminalStatuses...)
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
	if err := o.removeTask(ctx, name); err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: %w", err)
	}
	return nil
}

// reapOrphanTasks removes this bridge's AX tasks that have no journal
// activity row, as a lost journal leaves them, once AX last changed them
// before cutoff. Other bridges sharing the atespace use another runtime key,
// so the name prefix never matches their tasks.
func (o *Orchestrator) reapOrphanTasks(ctx context.Context, cutoff time.Time, active map[string]bool) error {
	known, err := o.store.Actors(ctx)
	if err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: actors: %w", err)
	}
	prefix := ax.TaskNamePrefix(o.runtimeKey)
	// Collect every page before deleting: AX pages by offset.
	var orphans []string
	for token := ""; ; {
		page, err := o.ax.ListTasks(ctx, o.axAtespace(), orphanPageSize, token)
		if err != nil {
			return fmt.Errorf("orchestrator: TTL sweep: list tasks: %w", err)
		}
		for _, t := range page.GetTasks() {
			name := t.GetMetadata().GetName()
			if strings.HasPrefix(name, prefix) && !active[name] && !slices.Contains(known, name) && idleSince(t, cutoff) {
				orphans = append(orphans, name)
			}
		}
		if token = page.GetNextPageToken(); token == "" {
			break
		}
	}

	var errs []error
	for _, name := range orphans {
		if err := o.reapOrphanTask(ctx, name); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// reapOrphanTask removes an orphan under its task lock unless a claim adopted
// it, journaling its activity, since the sweep listed it.
func (o *Orchestrator) reapOrphanTask(ctx context.Context, name string) error {
	unlock, ok := o.taskLocks.tryLock(name)
	if !ok {
		return nil
	}
	defer unlock()
	known, err := o.store.Actors(ctx)
	if err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: actors: %w", err)
	}
	if slices.Contains(known, name) {
		return nil
	}
	o.logger.Info("removing orphaned task", "task", name)
	if err := o.removeTask(ctx, name); err != nil {
		return fmt.Errorf("orchestrator: TTL sweep: orphan: %w", err)
	}
	return nil
}

func idleSince(t *v1.Task, cutoff time.Time) bool {
	last := lastChanged(t)
	return !last.IsZero() && last.Before(cutoff)
}

// lastChanged is when AX last changed the task: its metadata or, for a
// state transition, a condition. It is zero when AX reported no time.
func lastChanged(t *v1.Task) time.Time {
	var last time.Time
	stamps := []*timestamppb.Timestamp{t.GetMetadata().GetCreateTime(), t.GetMetadata().GetUpdateTime()}
	for _, c := range t.GetStatus().GetConditions() {
		stamps = append(stamps, c.GetUpdateTime())
	}
	for _, ts := range stamps {
		if ts != nil && ts.AsTime().After(last) {
			last = ts.AsTime()
		}
	}
	return last
}
