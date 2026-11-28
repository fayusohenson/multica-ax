package orchestrator

import (
	"context"
	"fmt"
	"slices"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// Run statuses: claimed -> submitting -> streaming -> finalizing -> done,
// with failed and cancelled as the other terminal states.
const (
	statusClaimed    journal.RunStatus = "claimed"
	statusSubmitting journal.RunStatus = "submitting"
	statusStreaming  journal.RunStatus = "streaming"
	statusFinalizing journal.RunStatus = "finalizing"
	statusFailed     journal.RunStatus = "failed"
	statusDone       journal.RunStatus = "done"
	statusCancelled  journal.RunStatus = "cancelled"
)

var (
	terminalStatuses = []journal.RunStatus{statusDone, statusFailed, statusCancelled}
	// inFlightStatuses hold their task: the TTL reaper and the shutdown
	// suspend leave it alone.
	inFlightStatuses = []journal.RunStatus{statusClaimed, statusSubmitting, statusStreaming, statusFinalizing}
	// leftoverStatuses are what a restart reconciles: in-flight runs, and
	// cancelled runs whose teardown may be incomplete.
	leftoverStatuses = append(slices.Clone(inFlightStatuses), statusCancelled)
	// wedgeableStatuses are failed by the watchdog once past their deadline;
	// a finalizing run's outcome is durable and reconciliation completes it.
	wedgeableStatuses = []journal.RunStatus{statusClaimed, statusSubmitting, statusStreaming}
)

func isTerminalStatus(status journal.RunStatus) bool {
	return slices.Contains(terminalStatuses, status)
}

// update applies fn to the stored run in one write and, once it committed,
// copies the stored run onto r. fn must not call the store.
func (o *Orchestrator) update(ctx context.Context, r *journal.Run, fn func(*journal.Run) error) error {
	var stored *journal.Run
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		if err := fn(rr); err != nil {
			return err
		}
		stored = rr
		return nil
	}); err != nil {
		return err
	}
	if stored != nil {
		*r = *stored
	}
	return nil
}

// commitTerminal journals a terminal event: its usage, in the write that
// moves the cursor onto it, so a replay at or below the journaled cursor never
// counts it twice. An event without a sequence cannot be told apart from its
// replay, so its usage is dropped. A completed turn (text non-nil) also commits the finalizing
// status and its final text unless the run is already terminal: a crash after
// this write leaves a finalizing run for reconciliation, a crash before it
// replays the event.
func (o *Orchestrator) commitTerminal(ctx context.Context, r *journal.Run, ev agentapi.Event, text *string) error {
	seq, valid := parseEventSeq(ev.ID)
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer cancel()
	if err := o.update(fctx, r, func(rr *journal.Run) error {
		if text != nil {
			if isTerminalStatus(rr.Status) {
				return nil
			}
			rr.Status = statusFinalizing
			rr.FinalText = *text
			rr.TurnCompleted = true
		}
		if !valid || seq <= cursorSeq(rr.EventCursor) {
			return nil
		}
		rr.Usage = append(rr.Usage, ev.Usage...)
		rr.EventCursor = ev.ID
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: journal terminal event of run %q: %w", r.ID, err)
	}
	return nil
}

// failure is how a run that cannot finish ends: notice is posted as an error
// transcript under key, and reason is what failRecovered reports via FailTask
// (a live run's error is reported by the claim loop instead). Empty fields are
// skipped.
type failure struct {
	reason, notice, key string
}

// fail moves r to failed unless it is already terminal and then, best-effort,
// posts notice under key, if set, and suspends the task. It never reports the
// failure to Multica: the claim loop reports a live run's error, failRecovered
// and the watchdog their own reason. It runs detached: the failure is often
// the run deadline itself, and a run left non-terminal would be failed again
// by the restart reconcile. It reports whether it wrote the transition.
func (o *Orchestrator) fail(ctx context.Context, r *journal.Run, notice, key string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
	defer cancel()
	transitioned, err := o.markFailed(ctx, r)
	if err != nil || !transitioned {
		return false, err
	}
	if notice != "" {
		if err := o.postRunNotice(ctx, r, multicaclient.MessageError, notice, key); err != nil {
			o.logger.Warn("post failure notice failed", "run", r.ID, "notice", key, "error", err)
		}
	}
	o.suspendAndTouch(ctx, r)
	return true, nil
}

// reportFailure best-effort reports a failed run's reason via FailTask, on a
// detached context.
func (o *Orchestrator) reportFailure(ctx context.Context, r *journal.Run, reason string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureTeardownTimeout)
	defer cancel()
	if err := o.multica.FailTask(ctx, runTask(r), reason); err != nil {
		o.logger.Warn("report failed run failed", "run", r.ID, "error", err)
	}
}

// markFailed moves r to failed unless it is already terminal and reports
// whether it wrote the transition.
func (o *Orchestrator) markFailed(ctx context.Context, r *journal.Run) (bool, error) {
	transitioned := false
	if err := o.update(ctx, r, func(rr *journal.Run) error {
		if isTerminalStatus(rr.Status) {
			return nil
		}
		rr.Status = statusFailed
		rr.PendingSubmit = nil
		transitioned = true
		return nil
	}); err != nil {
		return false, fmt.Errorf("orchestrator: mark run %q failed: %w", r.ID, err)
	}
	if transitioned {
		o.metrics.IncRunState(string(statusFailed))
	}
	return transitioned, nil
}

// markDone moves r to done and suspends its task.
func (o *Orchestrator) markDone(ctx context.Context, r *journal.Run) error {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer cancel()
	err := o.update(dctx, r, func(rr *journal.Run) error {
		rr.Status = statusDone
		return nil
	})
	if err == nil {
		o.metrics.IncRunState(string(statusDone))
	}
	o.suspendAndTouch(ctx, r)
	if err != nil {
		return fmt.Errorf("orchestrator: mark run %q done: %w", r.ID, err)
	}
	return nil
}

func (o *Orchestrator) postRunNotice(ctx context.Context, r *journal.Run, msgType, content, keySuffix string) error {
	return o.multica.PostTranscript(ctx, runTask(r), multicaclient.TranscriptMessage{
		Type:           msgType,
		Content:        content,
		IdempotencyKey: r.ID + ":" + keySuffix,
	})
}

// runTask rebuilds the minimal task identity PAT-based calls need.
func runTask(r *journal.Run) multicaclient.Task {
	return multicaclient.Task{
		TaskID:      r.ID,
		WorkspaceID: r.WorkspaceID,
		AgentID:     r.AgentID,
		Kind:        r.Kind,
		SessionID:   r.ProviderSessionID,
	}
}
