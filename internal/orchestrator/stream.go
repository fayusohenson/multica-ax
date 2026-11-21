package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// cursorFlushTimeout bounds journal writes made on a detached context after
// the run context expired.
const cursorFlushTimeout = 5 * time.Second

// defaultIdleWatchThreshold is how long a streaming run tolerates a silent
// event stream before probing the agent loop. Generous because a long tool
// call can be silent for minutes and a false alarm costs only one probe.
const defaultIdleWatchThreshold = 2 * time.Minute

// maxStreamReconnects bounds how many consecutive times streamLoop re-opens a
// stream that closed while the turn was still running; a new event resets it.
const maxStreamReconnects = 3

// crashRetrySeqShift offsets a crash retry's transcript seqs past the crashed
// session's while staying within int32; at most one retry runs.
const crashRetrySeqShift = 30

// errStreamRecovered reports that a silent stream's turn was recovered from
// session history and durably committed as finalizing.
var errStreamRecovered = errors.New("orchestrator: stream recovered from session history")

// turnState accumulates one provider turn; it is owned by one run goroutine.
type turnState struct {
	// FinalText is the assistant text assembled from message_part events.
	FinalText string
	// Files are the unique files successful tools returned, in first-seen
	// order; chat runs deliver them as artifacts.
	Files []provider.FileRef
	// Cursor is the last durably reported event ID. It never advances past
	// an event whose transcript was not posted.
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

// runDeadline returns the run's journaled deadline, or RunDeadline from now
// when none was recorded.
func (o *Orchestrator) runDeadline(r *journal.Run) time.Time {
	if !r.Deadline.IsZero() {
		return r.Deadline
	}
	return time.Now().Add(o.cfg.AX.RunDeadline)
}

func deadlineError(r *journal.Run, deadline time.Time) error {
	return fmt.Errorf("orchestrator: run %q deadline exceeded at %s", r.ID, deadline.UTC().Format(time.RFC3339))
}

// streamLoop consumes the provider event stream until turn_end; message_part
// alone never completes a turn.
//
// Events at or below the last seen sequence are skipped so a replaying server
// cannot duplicate transcripts; only a synthetic error event, which reuses the
// last sequence, is exempt. The in-memory skip mark advances immediately, but
// the durable cursor advances only once an event's transcript is posted, and
// every return path flushes it.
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
		if err := o.store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
			rr.EventCursor = cursor
			return nil
		}); err != nil {
			return fmt.Errorf("orchestrator: persist event cursor for run %q: %w", r.ID, err)
		}
		persisted = cursor
		lastFlush = time.Now()
		return nil
	}
	defer func() {
		fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
		defer fcancel()
		if ferr := flush(fctx, true); ferr != nil {
			err = errors.Join(err, ferr)
		}
	}()

	deadlineErr := deadlineError(r, deadline)
	// joinStreamErr adds the cause when the stream context, not the
	// operation itself, ended the attempt.
	joinStreamErr := func(opErr error) error {
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), opErr)
		}
		if sctx.Err() != nil {
			return errors.Join(deadlineErr, opErr)
		}
		return opErr
	}

	// subscribe opens the stream after cursor. A cursor past the session's end
	// means the agent server lost events, so it restarts at the current end.
	subscribe := func(cursor string) (<-chan provider.Event, error) {
		events, err := sess.Events(sctx, cursor)
		if errors.Is(err, provider.ErrCursorAhead) {
			o.logger.Warn("event cursor is past the session's end; resetting it", "run", r.ID, "cursor", cursor)
			latest, lerr := sess.LatestEventID(sctx)
			if lerr != nil {
				return nil, fmt.Errorf("orchestrator: reset event cursor for run %q: %w", r.ID, lerr)
			}
			lastSeen, _ = parseEventSeq(latest)
			durableSeq = lastSeen
			turn.Cursor = latest
			if err := flush(sctx, true); err != nil {
				return nil, err
			}
			events, err = sess.Events(sctx, latest)
		}
		if err != nil {
			return nil, fmt.Errorf("orchestrator: subscribe to provider events for run %q: %w", r.ID, err)
		}
		return events, nil
	}
	events, err := subscribe(r.EventCursor)
	if err != nil {
		return err
	}
	reconnects := 0

	// Poll Multica while streaming so a cancel, delete or server-side end
	// stops the sandbox turn. The first poll is one interval away.
	statusPoll := time.NewTicker(o.taskStatusInterval)
	defer statusPoll.Stop()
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
			// A silently dead stream must self-heal rather than run the
			// turn to its deadline.
			if time.Since(lastEventAt) >= o.idleWatch {
				if err := o.probeIdleStream(sctx, r, sess, turn); err != nil {
					return ignoreStreamRecovered(err)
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
				// The stream closed (router restart, network blip) while the
				// run is alive. The agent loop decides: idle means the turn
				// settled, busy means re-open the stream.
				if err := o.probeIdleStream(sctx, r, sess, turn); err != nil {
					return ignoreStreamRecovered(err)
				}
				reconnects++
				if reconnects > maxStreamReconnects {
					return fmt.Errorf("orchestrator: event stream ended before turn completion for run %q", r.ID)
				}
				sleepCtx(sctx, o.attachBackoff)
				cursor := turn.Cursor
				if lastSeen > 0 {
					cursor = strconv.FormatInt(lastSeen, 10)
				}
				if events, err = subscribe(cursor); err != nil {
					return err
				}
				continue
			}
			lastEventAt = time.Now()

			seq, valid := parseEventSeq(ev.ID)
			if valid && seq <= lastSeen && ev.Kind != provider.EventError {
				continue
			}
			if valid && seq > lastSeen {
				lastSeen = seq
			}
			reconnects = 0
			o.observeEventLag(ev)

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

			case provider.EventThinking:
				// Reasoning posts as its own transcript type and is never part
				// of the answer.
				if ev.Text != "" {
					if err := o.postEventTranscript(sctx, r, ev, "thinking"); err != nil {
						return joinStreamErr(err)
					}
				}

			case provider.EventToolCall:
				if err := o.postEventTranscript(sctx, r, ev, "tool_use"); err != nil {
					return joinStreamErr(err)
				}

			case provider.EventToolResult:
				for _, file := range ev.Files {
					turn.addFile(file)
				}
				if err := o.postEventTranscript(sctx, r, ev, "tool_result"); err != nil {
					return joinStreamErr(err)
				}

			case provider.EventTurnEnd:
				// Commit the terminal cursor, status and final text in one
				// write: a crash after it leaves a finalizing run for
				// reconciliation, a crash before it replays turn_end.
				terminal := ev.ID
				fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
				werr := o.store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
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
				if terminal != "" {
					turn.Cursor = terminal
					persisted = terminal
					r.EventCursor = terminal
				}
				r.Status = statusFinalizing
				return nil

			case provider.EventError:
				// An interrupted turn is a cancellation, not a failure.
				if ev.Cancelled {
					return o.handleInterruptedTurn(sctx, r, sess)
				}
				postErr := o.postEventTranscript(sctx, r, ev, "error")
				err := fmt.Errorf("orchestrator: provider error for run %q: %s", r.ID, ev.Text)
				if postErr != nil {
					return errors.Join(err, joinStreamErr(postErr))
				}
				if valid && seq > durableSeq {
					turn.Cursor = ev.ID
				}
				return err

			default:
				// Permission events are ephemeral and unknown kinds are
				// provider extensions: no transcript, but the cursor advances.
			}

			if valid && seq > durableSeq {
				turn.Cursor = ev.ID
				durableSeq = seq
			}
			if err := flush(sctx, false); err != nil {
				return err
			}
		}
	}
}

// ignoreStreamRecovered maps errStreamRecovered to nil: the run is durably
// finalizing and the caller's finalize completes it.
func ignoreStreamRecovered(err error) error {
	if errors.Is(err, errStreamRecovered) {
		return nil
	}
	return err
}

// probeIdleStream decides whether a silent or closed stream means the turn
// settled. If the agent loop is idle the recovered outcome is persisted and
// errStreamRecovered returned; if it is still running, or the probe fails
// transiently, streaming continues.
func (o *Orchestrator) probeIdleStream(ctx context.Context, r *journal.Run, sess provider.Session, turn *turnState) error {
	pctx, cancel := context.WithTimeout(ctx, o.recoveredTurnWait)
	defer cancel()
	err := sess.WaitIdle(pctx)
	switch {
	case err == nil:
		o.logger.Warn("provider event stream silent while the agent loop is idle; recovering the turn from session history", "run", r.ID)
		if err := o.persistRecoveredTurn(ctx, r, sess, turn); err != nil {
			return err
		}
		return errStreamRecovered
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, provider.ErrSessionClosed):
		return nil
	default:
		o.logger.Debug("idle-stream probe failed; retrying on the next tick", "run", r.ID, "error", err)
		return nil
	}
}

// postEventTranscript posts one event as a Multica transcript message, with
// bounded retries. The idempotency key is the task, provider session and
// durable event ID, so a replay or retry never duplicates a message and a
// crash retry's fresh session, which restarts its numbering, never collides.
func (o *Orchestrator) postEventTranscript(ctx context.Context, r *journal.Run, ev provider.Event, msgType string) error {
	msg := multicaclient.TranscriptMessage{
		Type:           msgType,
		Content:        ev.Text,
		IdempotencyKey: r.TaskID + ":" + r.ProviderSessionID + ":" + ev.ID,
		CreatedAt:      ev.Timestamp,
	}
	// Tool messages mirror the shape Multica's own daemon posts.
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
	// The daemon requires a seq; the durable event sequence keeps order, and
	// the crash-retry offset orders a retry's restarted numbering last.
	if seq, ok := parseEventSeq(ev.ID); ok {
		msg.Seq = int(seq) + r.CrashRetries<<crashRetrySeqShift
	}

	task := runTask(r)
	var lastErr error
	for i := range max(o.transcriptAttempts, 1) {
		if i > 0 && !sleepCtx(ctx, o.transcriptBackoff) {
			return ctx.Err()
		}
		if lastErr = o.multica.PostTranscript(ctx, task, msg); lastErr == nil {
			return nil
		}
	}
	o.metrics.IncTranscriptPostFailure()
	return fmt.Errorf("orchestrator: post transcript for event %s of run %q: %w", ev.ID, r.ID, lastErr)
}

// observeEventLag records the delivery lag of a timestamped event, clamping
// clock skew to zero.
func (o *Orchestrator) observeEventLag(ev provider.Event) {
	if ev.Timestamp.IsZero() {
		return
	}
	o.metrics.ObserveSSEEventLag(max(time.Since(ev.Timestamp).Seconds(), 0))
}

// parseEventSeq parses a provider event ID (a decimal durable sequence). Only
// positive values are valid; synthetic error events may carry "0".
func parseEventSeq(id string) (int64, bool) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// maxCursor returns the numerically greater cursor; an invalid cursor loses,
// and with two invalid cursors current wins.
func maxCursor(current, latest string) string {
	cur, curOK := parseEventSeq(current)
	lat, latOK := parseEventSeq(latest)
	if latOK && (!curOK || lat > cur) {
		return latest
	}
	return current
}

// drainBootstrapTurn consumes the clone turn without posting transcripts and
// returns its terminal event ID. An error event, an early stream close or the
// deadline fails the run: the clone is idempotent, so failing into a retry is
// simpler than reconnecting.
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
					return "", o.handleInterruptedTurn(sctx, r, sess)
				}
				return "", fmt.Errorf("orchestrator: bootstrap turn failed for run %q: %s", r.ID, ev.Text)
			}
		}
	}
}
