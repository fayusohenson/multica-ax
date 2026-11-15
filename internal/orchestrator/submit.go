package orchestrator

import (
	"context"
	cryptorand "crypto/rand"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// newPendingID is a package variable so tests can force the ULID failure path.
var newPendingID = func() (string, error) {
	id, err := ulid.New(ulid.Timestamp(time.Now()), cryptorand.Reader)
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// submitTurn submits the prompt with at-most-once semantics:
//
//  1. Generate the client-side PendingID (ULID) — before any side effect.
//  2. Commit status=submitting + PendingSubmit to the journal.
//  3. Send the prompt.
//  4. Success -> status=streaming, pending cleared.
//  5. Ambiguous failure -> search session history for the exact submission and
//     NEVER resend. Exhausted recovery -> status=failed, one error transcript,
//     actor suspended.
func (o *Orchestrator) submitTurn(ctx context.Context, r *journal.Run, sess provider.Session, prompt string) error {
	pendingID, err := newPendingID()
	if err != nil {
		return fmt.Errorf("orchestrator: generate pending id: %w", err)
	}
	now := time.Now().UTC()
	pending := &journal.PendingSubmit{PendingID: pendingID, Text: prompt, SentAt: now}

	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.Status = statusSubmitting
		rr.PendingSubmit = pending
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: record submission intent: %w", err)
	}
	r.Status = statusSubmitting
	r.PendingSubmit = pending

	providerMsgID, sendErr := sess.SendPrompt(ctx, prompt)
	if sendErr == nil {
		// markStreaming durably records the provider message ID before
		// clearing the pending marker, so a crash in between still leaves
		// the ID behind.
		return o.markStreaming(ctx, r, providerMsgID)
	}

	// Only a cancelled caller context is cancellation. A live ctx makes every
	// send error (transport, 5xx, or a wrapped deadline/canceled from the
	// provider's own HTTP client) ambiguous, so it goes through history search.
	if ctx.Err() != nil {
		return fmt.Errorf("orchestrator: submit prompt: %w", sendErr)
	}
	// Best effort: history recovery can still succeed if this write fails.
	_ = o.recordProviderMsgID(ctx, r, providerMsgID)

	return o.recoverSubmit(ctx, r, sess, prompt, providerMsgID)
}

// recordProviderMsgID durably stores the provider's message ID on the pending
// marker while it exists. It never resurrects a cleared marker.
func (o *Orchestrator) recordProviderMsgID(ctx context.Context, r *journal.Run, providerMsgID string) error {
	if providerMsgID == "" {
		return nil
	}
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		if rr.PendingSubmit != nil {
			rr.PendingSubmit.ProviderMsgID = providerMsgID
		}
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: record provider message id: %w", err)
	}
	if r.PendingSubmit != nil {
		r.PendingSubmit.ProviderMsgID = providerMsgID
	}
	return nil
}

// markStreaming commits the provider message ID, then clears the durable
// pending marker and marks the run streaming in a separate transaction.
func (o *Orchestrator) markStreaming(ctx context.Context, r *journal.Run, providerMsgID string) error {
	if err := o.recordProviderMsgID(ctx, r, providerMsgID); err != nil {
		return err
	}
	if err := o.Store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
		rr.Status = statusStreaming
		rr.PendingSubmit = nil
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: mark streaming: %w", err)
	}
	r.Status = statusStreaming
	r.PendingSubmit = nil
	return nil
}

// recoverSubmit searches session history for the ambiguous submission, polling
// on the configured cadence until the attempt budget or window is exhausted.
func (o *Orchestrator) recoverSubmit(ctx context.Context, r *journal.Run, sess provider.Session, prompt, providerMsgID string) error {
	window := o.submitWindow
	if window <= 0 {
		window = defaultSubmitWindow
	}
	return o.recoverSubmitWithin(ctx, r, sess, prompt, providerMsgID, window)
}

// recoverSubmitWithin is recoverSubmit with an explicit window. Reconciliation
// passes only the window that remains after a restart, so a young pending
// submission is resolved within its original budget instead of being left
// submitting until a later pass.
func (o *Orchestrator) recoverSubmitWithin(ctx context.Context, r *journal.Run, sess provider.Session, prompt, providerMsgID string, window time.Duration) error {
	attempts := max(o.submitAttempts, 1)
	start := time.Now()

	for i := range attempts {
		if i > 0 {
			if !sleepCtx(ctx, o.submitInterval) {
				return ctx.Err()
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if matchedID, found, err := o.historyHasPrompt(ctx, sess, prompt, providerMsgID); err == nil && found {
			if err := o.markStreaming(ctx, r, matchedID); err != nil {
				return err
			}
			return nil
		}

		// Stop early if the next check could not fit inside the window.
		if window > 0 && time.Since(start)+o.submitInterval > window {
			break
		}
	}

	return o.expireSubmit(ctx, r)
}

// historyHasPrompt reports whether the session history contains the exact
// submission, matching either the prompt text or the provider message ID when
// one was returned. On a match it returns the matched provider message ID so it
// can be persisted before the pending marker is cleared.
func (o *Orchestrator) historyHasPrompt(ctx context.Context, sess provider.Session, prompt, providerMsgID string) (string, bool, error) {
	msgs, err := sess.History(ctx)
	if err != nil {
		return "", false, err
	}
	for _, msg := range msgs {
		if msg.Text == prompt || (providerMsgID != "" && msg.ID == providerMsgID) {
			return msg.ID, true, nil
		}
	}
	return "", false, nil
}

// expireSubmit is the terminal path for an unconfirmed submission. It fails the
// run, posts exactly one error transcript, and suspends the actor best-effort.
// Unguarded on purpose: an unconfirmed submission always rewrites the status,
// and the transcript replaces the FailTask that ClaimLoop or reconciliation
// reports itself.
func (o *Orchestrator) expireSubmit(ctx context.Context, r *journal.Run) error {
	_, err := o.failTerminalRun(ctx, r, failSpec{
		clearPending: true,
		notice:       "submission unconfirmed",
		noticeKey:    "submission-unconfirmed",
		suspend:      suspendBare,
	})
	if err != nil {
		return fmt.Errorf("orchestrator: fail unconfirmed submission: %w", err)
	}
	r.Status = statusFailed
	r.PendingSubmit = nil

	return fmt.Errorf("orchestrator: submission unconfirmed for run %q", r.ID)
}

// sleepCtx waits for d, returning false if the context is cancelled first.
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
