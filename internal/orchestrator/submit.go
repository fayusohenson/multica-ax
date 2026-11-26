package orchestrator

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// newPendingID is a variable so tests can force the ULID failure path.
var newPendingID = func() (string, error) {
	id, err := ulid.New(ulid.Timestamp(time.Now()), cryptorand.Reader)
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// errSubmitUnconfirmed reports a follow-up submission history never
// confirmed; the agent may still have received it.
var errSubmitUnconfirmed = errors.New("orchestrator: submission unconfirmed")

// submitTurn submits the prompt with at-most-once semantics: the pending
// submission is journaled before the send, and an ambiguous send failure is
// resolved by searching session history, never by resending.
func (o *Orchestrator) submitTurn(ctx context.Context, r *journal.Run, sess provider.Session, prompt string) error {
	return o.submit(ctx, r, sess, prompt, o.expireSubmit)
}

// submitSupplementTurn is submitTurn for a follow-up turn: an unconfirmed
// submission returns errSubmitUnconfirmed without failing the run, whose
// completed turn still finalizes.
func (o *Orchestrator) submitSupplementTurn(ctx context.Context, r *journal.Run, sess provider.Session, prompt string) error {
	return o.submit(ctx, r, sess, prompt, expireUnconfirmed)
}

// expireUnconfirmed leaves the run as it is and returns errSubmitUnconfirmed.
func expireUnconfirmed(context.Context, *journal.Run) error { return errSubmitUnconfirmed }

func (o *Orchestrator) submit(ctx context.Context, r *journal.Run, sess provider.Session, prompt string, expire func(context.Context, *journal.Run) error) error {
	pendingID, err := newPendingID()
	if err != nil {
		return fmt.Errorf("orchestrator: generate pending id: %w", err)
	}
	pending := &journal.PendingSubmit{PendingID: pendingID, Text: prompt, SentAt: time.Now().UTC()}

	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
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
		return o.markStreaming(ctx, r, providerMsgID)
	}
	// Only a cancelled caller context is cancellation; with a live ctx every
	// send error, including a wrapped deadline from the provider's own HTTP
	// client, is ambiguous.
	if ctx.Err() != nil {
		return fmt.Errorf("orchestrator: submit prompt: %w", sendErr)
	}
	// Best effort: history recovery can still succeed without it.
	_ = o.recordProviderMsgID(ctx, r, providerMsgID)
	return o.recoverSubmit(ctx, r, sess, *pending, providerMsgID, o.submitWindow, expire)
}

// recordProviderMsgID stores the provider's message ID on the pending marker
// while it exists; it never resurrects a cleared marker.
func (o *Orchestrator) recordProviderMsgID(ctx context.Context, r *journal.Run, providerMsgID string) error {
	if providerMsgID == "" {
		return nil
	}
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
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

// markStreaming records the provider message ID, then clears the pending
// marker and marks the run streaming in a second write, so a crash in between
// still leaves the ID behind.
func (o *Orchestrator) markStreaming(ctx context.Context, r *journal.Run, providerMsgID string) error {
	if err := o.recordProviderMsgID(ctx, r, providerMsgID); err != nil {
		return err
	}
	if err := o.store.UpdateRun(ctx, r.ID, func(rr *journal.Run) error {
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

// recoverSubmit polls session history for an ambiguous submission until the
// attempt budget or window is exhausted, then calls expire.
func (o *Orchestrator) recoverSubmit(ctx context.Context, r *journal.Run, sess provider.Session, pending journal.PendingSubmit, providerMsgID string, window time.Duration, expire func(context.Context, *journal.Run) error) error {
	start := time.Now()
	for i := range max(o.submitAttempts, 1) {
		if i > 0 && !sleepCtx(ctx, o.submitInterval) {
			return ctx.Err()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if matchedID, found, err := historyHasPrompt(ctx, sess, pending, providerMsgID); err == nil && found {
			return o.markStreaming(ctx, r, matchedID)
		}
		// Stop early if the next check could not fit inside the window.
		if window > 0 && time.Since(start)+o.submitInterval > window {
			break
		}
	}
	return expire(ctx, r)
}

// submitClockSkew bounds how far the agent server's clock may lag the
// bridge's when matching a submission by text.
const submitClockSkew = time.Minute

// historyHasPrompt reports whether session history contains the submission,
// by provider message ID or by prompt text, and returns the matched message
// ID. A text match must be a user message no older than the submission, so
// an identical prompt from an earlier turn never confirms this one.
func historyHasPrompt(ctx context.Context, sess provider.Session, pending journal.PendingSubmit, providerMsgID string) (string, bool, error) {
	msgs, err := sess.History(ctx)
	if err != nil {
		return "", false, err
	}
	notBefore := pending.SentAt.Add(-submitClockSkew)
	for _, msg := range msgs {
		if providerMsgID != "" && msg.ID == providerMsgID {
			return msg.ID, true, nil
		}
		if msg.Role == "user" && msg.Text == pending.Text && (pending.SentAt.IsZero() || !msg.Timestamp.Before(notBefore)) {
			return msg.ID, true, nil
		}
	}
	return "", false, nil
}

// expireSubmit fails a run whose submission could not be confirmed, posting
// one error transcript and suspending the task. It is unguarded on purpose: an
// unconfirmed submission always rewrites the status.
func (o *Orchestrator) expireSubmit(ctx context.Context, r *journal.Run) error {
	if _, err := o.failTerminalRun(ctx, r, failSpec{
		clearPending: true,
		notice:       "submission unconfirmed",
		noticeKey:    "submission-unconfirmed",
		suspend:      true,
	}); err != nil {
		return fmt.Errorf("orchestrator: fail unconfirmed submission: %w", err)
	}
	r.Status = statusFailed
	r.PendingSubmit = nil
	return fmt.Errorf("orchestrator: submission unconfirmed for run %q", r.ID)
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
