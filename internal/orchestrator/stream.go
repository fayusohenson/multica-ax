package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// cursorFlushTimeout bounds the final cursor write when the run context is
// already expired (the journal must stay durable even on the failure path).
const cursorFlushTimeout = 5 * time.Second

// turnState accumulates one provider turn. It is owned by a single run
// goroutine; transcripts and completion are derived from it.
type turnState struct {
	// FinalText is the assistant text assembled from message_part events.
	FinalText string
	// Files holds the unique files successful tools returned during the turn,
	// in first-seen order. They are the artifacts delivered on chat runs.
	Files []provider.FileRef
	// SawTurnEnd reports whether the terminal turn_end event was seen.
	SawTurnEnd bool
	// SawError reports whether a terminal provider error event was seen.
	SawError bool
	// Cursor is the last durable event ID successfully reported (or the
	// terminal marker). It never advances past an unreported event.
	Cursor string
}

func (t *turnState) addFile(file provider.FileRef) {
	uri := strings.TrimSpace(file.URI)
	if uri == "" {
		return
	}
	for _, existing := range t.Files {
		if existing.URI == uri {
			return
		}
	}
	t.Files = append(t.Files, file)
}

// runDeadline returns the run's deadline, falling back to RunDeadline from now
// when the journal record does not carry one.
func (o *Orchestrator) runDeadline(r *journal.Run) time.Time {
	if !r.Deadline.IsZero() {
		return r.Deadline
	}
	return time.Now().Add(o.Cfg.Substrate.RunDeadline)
}

// deadlineError renders the run deadline failure. It never includes event text.
func deadlineError(r *journal.Run, deadline time.Time) error {
	return fmt.Errorf("orchestrator: run %q deadline exceeded at %s", r.ID, deadline.UTC().Format(time.RFC3339))
}

// streamLoop consumes the provider event stream until the turn completes.
//
// Ordering/idempotency: progress events at or below the last seen numeric ID are
// skipped (a server that ignores the exclusive `after` must not duplicate
// transcripts). Only a synthetic provider `error` event is exempt from the
// skip, because it reuses the last durable sequence.
//
// Cursor invariant: the in-memory "last seen" advances immediately for skip
// logic, but the durable cursor (turn.Cursor) advances only after a transcript
// post succeeds (or for skipped/no-post events). Every return path force-flushes
// the durable cursor.
//
// Completion is turn_end only (R19: V2's session.execution.succeeded is
// terminal and already projects idle). message_part alone never completes.
func (o *Orchestrator) streamLoop(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) (err error) {
	deadline := o.runDeadline(r)
	sctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	turn.Cursor = r.EventCursor
	lastSeen, _ := parseEventSeq(turn.Cursor)
	durableSeq := lastSeen
	persisted := turn.Cursor
	var lastFlush time.Time

	flush := func(fctx context.Context, force bool) error {
		if turn.Cursor == persisted {
			return nil
		}
		if !force && !lastFlush.IsZero() && time.Since(lastFlush) < o.cursorFlushInterval {
			return nil
		}
		cursor := turn.Cursor
		if err := o.Store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
			rr.EventCursor = cursor
			return nil
		}); err != nil {
			return fmt.Errorf("orchestrator: persist event cursor for run %q: %w", r.ID, err)
		}
		persisted = cursor
		lastFlush = time.Now()
		return nil
	}

	// Force-flush the durable cursor on every return path (Important 4). The
	// detached context keeps the journal write possible when the run context
	// already expired.
	defer func() {
		fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
		defer fcancel()
		if ferr := flush(fctx, true); ferr != nil {
			err = errors.Join(err, ferr)
		}
	}()

	deadlineErr := deadlineError(r, deadline)

	// joinStreamErr augments a failure with the run-context cause when the
	// stream context (not the operation) is what ended the attempt.
	joinStreamErr := func(opErr error) error {
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), opErr)
		}
		if sctx.Err() != nil {
			return errors.Join(deadlineErr, opErr)
		}
		return opErr
	}

	events, err := sess.Events(sctx, r.EventCursor)
	if err != nil {
		return fmt.Errorf("orchestrator: subscribe to provider events for run %q: %w", r.ID, err)
	}
	// reconnects counts channel re-opens after a close that the agent-loop
	// probe judged a live turn. maxStreamReconnects bounds transient router
	// failures (restart, network blip); beyond it the run fails instead of
	// spinning against a hard-down router for the rest of its deadline.
	reconnects := 0

	// Poll the task status while streaming: a Multica cancel, delete, or
	// server-side failure must stop the sandbox turn instead of letting it run
	// to its own completion. The first tick is one interval away, so short
	// turns never pay for a status call.
	statusPoll := time.NewTicker(o.statusPollInterval())
	defer statusPoll.Stop()

	// lastEventAt is the receive time of the most recent provider event (or
	// the loop start). A stream that goes quiet is probed against the
	// session's agent loop once the threshold passes: a silently dead stream
	// must self-heal instead of running the turn to its deadline as a zombie.
	lastEventAt := time.Now()

	for {
		select {
		case <-sctx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return deadlineErr

		case <-statusPoll.C:
			if err := o.checkTaskStatus(sctx, r, sess); err != nil {
				return err
			}
			if time.Since(lastEventAt) >= o.idleWatchThreshold() {
				if err := o.probeIdleStream(sctx, r, sess, turn); err != nil {
					if errors.Is(err, errStreamRecovered) {
						// The run is durably finalizing; the caller's
						// finalize completes it.
						return nil
					}
					return err
				}
			}

		case ev, ok := <-events:
			if !ok {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if sctx.Err() != nil {
					return deadlineErr
				}
				// The stream closed without a context error (router restart,
				// network blip) while the actor and its turn are alive. The
				// agent loop is the truth: idle means the turn settled and the
				// recovered outcome is persisted (HandleTask's finalize then
				// completes it with the live task); busy means the turn is
				// still running and the stream is re-opened. Transient probe
				// errors reconnect too: the next close re-probes.
				if perr := o.probeIdleStream(sctx, r, sess, turn); perr != nil {
					if errors.Is(perr, errStreamRecovered) {
						// The run is durably finalizing; the caller's
						// finalize completes it.
						return nil
					}
					return perr
				}
				reconnects++
				if reconnects > maxStreamReconnects {
					return fmt.Errorf("orchestrator: event stream ended before turn completion for run %q", r.ID)
				}
				// Back off so a hard-down router is not hammered, then
				// re-subscribe from the in-memory last-seen sequence (when it
				// is a valid cursor, else turn.Cursor) so already-seen events
				// are not replayed.
				sleepCtx(sctx, o.attachBackoff)
				cursor := turn.Cursor
				if lastSeen > 0 {
					cursor = strconv.FormatInt(lastSeen, 10)
				}
				events, err = sess.Events(sctx, cursor)
				if err != nil {
					return fmt.Errorf("orchestrator: subscribe to provider events for run %q: %w", r.ID, err)
				}
				continue
			}
			lastEventAt = time.Now()

			seq, valid := parseEventSeq(ev.ID)
			// Replays of already-reported progress (including an old turn_end
			// at/below the starting baseline) are skipped. Only a synthetic
			// error event reusing the last seq may bypass this.
			if valid && seq <= lastSeen && ev.Kind != provider.EventError {
				continue
			}
			// In-memory skip state advances immediately, before any I/O.
			if valid && seq > lastSeen {
				lastSeen = seq
			}
			// SSE lag is observable only for events the provider timestamped.
			o.observeEventLag(ev)
			// reported gates the durable cursor: only events whose transcript
			// (if any) was successfully posted may move it forward.
			reported := false

			switch ev.Kind {
			case provider.EventMessagePart:
				if ev.Text != "" {
					if turn.FinalText != "" {
						turn.FinalText += "\n"
					}
					turn.FinalText += ev.Text
				}
				if err := o.postEventTranscript(sctx, r, ev, "text"); err != nil {
					return joinStreamErr(err)
				}
				reported = true

			case provider.EventThinking:
				// The reasoning trace posts as its own transcript type (the
				// shape Multica's own daemon posts) and never joins
				// FinalText: thinking is not the answer.
				if ev.Text != "" {
					if err := o.postEventTranscript(sctx, r, ev, "thinking"); err != nil {
						return joinStreamErr(err)
					}
				}
				reported = true

			case provider.EventToolCall:
				if err := o.postEventTranscript(sctx, r, ev, "tool_use"); err != nil {
					return joinStreamErr(err)
				}
				reported = true

			case provider.EventToolResult:
				for _, file := range ev.Files {
					turn.addFile(file)
				}
				if err := o.postEventTranscript(sctx, r, ev, "tool_result"); err != nil {
					return joinStreamErr(err)
				}
				reported = true

			case provider.EventPermission:
				// No transcript: permissions are ephemeral and never part of
				// the reported execution. The cursor may still advance.
				reported = true

			case provider.EventTurnEnd:
				// Unrecoverable completion window: persist the terminal cursor,
				// status and final text in one write. A crash after this leaves
				// a durably finalizing run for reconciliation to finish; a crash before
				// it re-delivers turn_end on replay.
				terminal := ev.ID
				fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
				werr := o.Store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
					rr.Status = statusFinalizing
					if terminal != "" {
						rr.EventCursor = terminal
					}
					rr.FinalText = turn.FinalText
					return nil
				})
				fcancel()
				if werr != nil {
					return fmt.Errorf("orchestrator: persist completion of run %q: %w", r.ID, werr)
				}
				turn.SawTurnEnd = true
				if terminal != "" {
					turn.Cursor = terminal
					persisted = terminal
					r.EventCursor = terminal
				}
				r.Status = statusFinalizing
				return nil

			case provider.EventError:
				// An interrupted turn is a cancellation, not a run failure. The
				// provider reports the reason (user, shutdown, superseded,
				// inactivity) on the same terminal event, so classify it and
				// tear the run down instead of failing it.
				if ev.Cancelled {
					turn.SawError = true
					return o.handleInterruptedTurn(sctx, r, sess)
				}
				turn.SawError = true
				// Post the failure before returning it, with the same
				// idempotency scheme as every other transcript.
				postErr := o.postEventTranscript(sctx, r, ev, "error")
				err := fmt.Errorf("orchestrator: provider error for run %q: %s", r.ID, ev.Text)
				if postErr != nil {
					return errors.Join(err, joinStreamErr(postErr))
				}
				// The error transcript was reported successfully, so its
				// cursor may advance; the deferred flush persists it.
				if valid && seq > durableSeq {
					turn.Cursor = ev.ID
				}
				return err

			default:
				// Unknown kinds are provider extensions; advance the cursor
				// but do not invent a transcript.
				reported = true
			}

			if reported && valid && seq > durableSeq {
				turn.Cursor = ev.ID
				durableSeq = seq
			}
			if err := flush(sctx, false); err != nil {
				return err
			}
		}
	}
}

// defaultIdleWatchThreshold is how long a streaming run tolerates a silent
// event stream before probing the session's agent loop. Generous on purpose:
// a long tool call can produce no events for minutes, and a false alarm only
// costs one bounded probe.
const defaultIdleWatchThreshold = 2 * time.Minute

// maxStreamReconnects bounds how many times streamLoop re-opens the event
// stream after a channel close without a context error. Transient router
// failures recover within a few re-opens; more means the router is hard down
// and the run fails (at its own deadline) instead of spinning.
const maxStreamReconnects = 3

func (o *Orchestrator) idleWatchThreshold() time.Duration {
	if o.idleWatch > 0 {
		return o.idleWatch
	}
	return defaultIdleWatchThreshold
}

// errStreamRecovered is returned by probeIdleStream when the dead-stream
// recovery persisted the turn's recovered outcome (durably finalizing): the
// caller must stop streaming and let HandleTask's normal finalize complete
// the run WITH the live task (the restart path finalizes differently, via
// finalizeTurnEndedWhileAway).
var errStreamRecovered = errors.New("orchestrator: stream recovered from session history")

// probeIdleStream decides whether a silent event stream means a dead turn.
// The session's agent loop is the truth: idle (WaitIdle returns) means the
// turn settled without the stream delivering turn_end, so the recovered
// outcome is persisted exactly like the restart path (persistRecoveredTurn)
// and the caller finalizes; still running (probe deadline exceeded) keeps
// streaming; other probe errors are transient and retried on the next tick.
func (o *Orchestrator) probeIdleStream(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) error {
	pctx, cancel := context.WithTimeout(ctx, o.recoveredTurnWait)
	defer cancel()
	err := sess.WaitIdle(pctx)
	switch {
	case err == nil:
		o.logger.Warn("provider event stream silent while the agent loop is idle; recovering the turn from session history", "run", r.ID)
		if rerr := o.persistRecoveredTurn(ctx, r, sess, turn); rerr != nil {
			return rerr
		}
		return errStreamRecovered
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, provider.ErrSessionClosed):
		// The turn is still running (or the session is being torn down);
		// keep streaming and re-probe on a later tick.
		return nil
	default:
		o.logger.Debug("idle-stream probe failed; retrying on the next tick", "run", r.ID, "error", err)
		return nil
	}
}

// postEventTranscript posts one event as a Multica transcript message using the
// deadline-scoped run context. The idempotency key is derived from the task and
// the durable event ID, so a replay or a retry can never duplicate the message.
// A server-side duplicate is success: the daemon returns 200 for an
// already-seen key (extraction doc §4), so no special handling is required.
func (o *Orchestrator) postEventTranscript(ctx context.Context, r *journal.Run, ev provider.Event, msgType string) error {
	task := runTask(r)
	msg := multicaclient.TranscriptMessage{
		Type:           msgType,
		Content:        ev.Text,
		IdempotencyKey: r.TaskID + ":" + ev.ID,
		CreatedAt:      ev.Timestamp,
	}
	// Tool messages carry the same structure Multica's own daemon posts:
	// tool name and call id on both halves of the pair, the decoded input
	// object on tool_use, and the result text on tool_result's Output.
	switch msgType {
	case "tool_use":
		msg.CallID = ev.CallID
		msg.Tool = ev.Tool
		if ev.Input != nil {
			msg.Input = ev.Input
			msg.Content = ""
		}
	case "tool_result":
		msg.CallID = ev.CallID
		msg.Tool = ev.Tool
		msg.Content = ""
		msg.Output = ev.Text
	}
	// The daemon requires a seq on every message; the event's durable sequence
	// is monotonic per session and keeps the reported transcript ordered.
	if seq, ok := parseEventSeq(ev.ID); ok {
		msg.Seq = int(seq)
	}

	attempts := max(o.transcriptAttempts, 1)
	var lastErr error
	for i := range attempts {
		if i > 0 && !sleepCtx(ctx, o.transcriptBackoff) {
			return ctx.Err()
		}
		if err := o.Multica.PostTranscript(ctx, task, msg); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	o.incTranscriptPostFailure()
	return fmt.Errorf("orchestrator: post transcript for event %s of run %q: %w", ev.ID, r.ID, lastErr)
}

// observeEventLag records the SSE delivery lag for one provider event. Lag is
// observable only for events the provider timestamped; a negative lag (a
// future timestamp, e.g. clock skew) is clamped to zero.
func (o *Orchestrator) observeEventLag(ev provider.Event) {
	if ev.Timestamp.IsZero() {
		return
	}
	lag := time.Since(ev.Timestamp).Seconds()
	if lag < 0 {
		lag = 0
	}
	o.observeSSEEventLag(lag)
}

// parseEventSeq parses a provider event ID (a decimal durable sequence). Only
// positive values are valid cursors; synthetic error events may reuse the last
// sequence or carry "0", which must not advance the mark.
func parseEventSeq(id string) (int64, bool) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// maxCursor returns the numerically greater of two cursor strings. Invalid or
// empty cursors lose to valid ones; two invalid cursors return current.
func maxCursor(current, latest string) string {
	cur, curOK := parseEventSeq(current)
	lat, latOK := parseEventSeq(latest)
	if !latOK {
		return current
	}
	if !curOK || lat > cur {
		return latest
	}
	return current
}

// drainBootstrapTurn consumes the bootstrap (clone) turn's events without
// posting transcripts, returning the terminal event ID. A turn that errors, a
// stream that closes early, or a deadline all fail the run: the idempotent clone
// prompt covers crash retries, but a bootstrap whose result cannot be observed
// is not a usable workspace.
//
// No reconnect on stream close (unlike streamLoop): the bootstrap drain is
// short and a re-open would re-deliver its whole window, so failing into the
// idempotent retry is simpler and safe.
func (o *Orchestrator) drainBootstrapTurn(ctx context.Context, r *journal.Run, sess provider.Session, baseline string) (string, error) {
	deadline := o.runDeadline(r)
	sctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	events, err := sess.Events(sctx, baseline)
	if err != nil {
		return "", fmt.Errorf("orchestrator: subscribe to bootstrap events for run %q: %w", r.ID, err)
	}
	lastSeen, _ := parseEventSeq(baseline)

	for {
		select {
		case <-sctx.Done():
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return "", deadlineError(r, deadline)

		case ev, ok := <-events:
			if !ok {
				if ctx.Err() != nil {
					return "", ctx.Err()
				}
				if sctx.Err() != nil {
					return "", deadlineError(r, deadline)
				}
				return "", fmt.Errorf("orchestrator: bootstrap turn ended before completion for run %q", r.ID)
			}
			seq, valid := parseEventSeq(ev.ID)
			// Replays of already-drained progress (including events at/below
			// the baseline) are skipped; a synthetic error event reusing the
			// last sequence is exempt, mirroring streamLoop above.
			if valid && seq <= lastSeen && ev.Kind != provider.EventError {
				continue
			}
			if valid {
				lastSeen = seq
			}
			o.observeEventLag(ev)
			switch ev.Kind {
			case provider.EventTurnEnd:
				return ev.ID, nil
			case provider.EventError:
				if ev.Cancelled {
					// An interrupted bootstrap turn is a cancellation, not a
					// run failure: use the same teardown as the task turn so
					// the actor is aborted and suspended (or deleted when the
					// task is gone).
					return "", o.handleInterruptedTurn(sctx, r, sess)
				}
				return "", fmt.Errorf("orchestrator: bootstrap turn failed for run %q: %s", r.ID, ev.Text)
			}
		}
	}
}
