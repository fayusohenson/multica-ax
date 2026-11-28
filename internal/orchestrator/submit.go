package orchestrator

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/fayusohenson/multica-ax/internal/journal"
)

// errSubmitUnconfirmed reports a submission no send confirmed; the agent may
// still have received it.
var errSubmitUnconfirmed = errors.New("orchestrator: submission unconfirmed")

// failUnconfirmed fails a run whose submission no send confirmed.
var failUnconfirmed = failure{reason: "submission unconfirmed", notice: "submission unconfirmed", key: "submission-unconfirmed"}

// submit submits the prompt with at-most-once semantics: its prompt ID is
// journaled before the send, and an ambiguous send is resent with the same
// ID, which the agent server admits only once. A submission that stays
// unconfirmed returns errSubmitUnconfirmed and leaves the run as it is:
// whether that fails the run is the caller's call.
func (o *Orchestrator) submit(ctx context.Context, r *journal.Run, sess Session, prompt string) error {
	id := newPromptID()
	if err := o.update(ctx, r, func(rr *journal.Run) error {
		rr.Status = statusSubmitting
		rr.PendingSubmit = &journal.PendingSubmit{PromptID: id}
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: record submission intent: %w", err)
	}

	var sendErr error
	for i := range max(o.submitAttempts, 1) {
		if i > 0 && !sleepCtx(ctx, o.submitInterval) {
			break
		}
		if sendErr = sess.SendPrompt(ctx, id, prompt); sendErr == nil {
			return o.markStreaming(ctx, r)
		}
		// Only a cancelled caller context is cancellation; with a live ctx
		// every send error, including a wrapped deadline from the agent
		// client's own HTTP client, is ambiguous.
		if ctx.Err() != nil {
			break
		}
		o.logger.Warn("prompt submission failed; resending it", "run", r.ID, "attempt", i+1, "error", sendErr)
	}
	if ctx.Err() != nil {
		return fmt.Errorf("orchestrator: submit prompt: %w", errors.Join(ctx.Err(), sendErr))
	}
	return fmt.Errorf("%w for run %q: %w", errSubmitUnconfirmed, r.ID, sendErr)
}

func newPromptID() string { return "prm_" + rand.Text() }

// markStreaming clears the pending marker of a confirmed submission.
func (o *Orchestrator) markStreaming(ctx context.Context, r *journal.Run) error {
	if err := o.update(ctx, r, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.PendingSubmit = nil
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: mark streaming: %w", err)
	}
	return nil
}

// sleepCtx waits for d and reports false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
