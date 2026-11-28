package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/journal"
)

// handleCrash repairs a task whose sandbox crashed while the bridge was down
// and reports whether it was crashed. AX cannot revert a crashed task, so it
// is deleted and the next claim's ensure recreates it. A finalizing run's
// outcome is durable, so reconciliation completes it without a task; a
// cancelled run's turn died with the sandbox, so nothing is left to tear
// down; any other run fails, since a restart has no task credential to retry
// its turn with and Multica must trigger it again.
func (o *Orchestrator) handleCrash(ctx context.Context, r *journal.Run) (bool, error) {
	t, err := o.ax.GetTask(ctx, o.axAtespace(), r.ActorName)
	if errors.Is(err, ax.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("orchestrator: task %q state for crash recovery: %w", r.ActorName, err)
	}
	if !isCrashedTask(t) {
		return false, nil
	}
	if err := o.deleteTaskAndGateway(ctx, r.ActorName); err != nil {
		return true, err
	}
	if r.Status != statusFinalizing && r.Status != statusCancelled {
		return true, o.failRecovered(ctx, r, failCrashed, nil)
	}
	return true, nil
}
