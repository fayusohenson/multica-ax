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
	v1 "github.com/google/ax/pkg/apis/v1alpha1"
)

// cursorFlushTimeout bounds journal writes made on a detached context after
// the run context expired.
const cursorFlushTimeout = 5 * time.Second

// defaultIdleWatchThreshold is how long a streaming run tolerates a silent
// event stream before probing the agent loop. Generous because a long tool
// call can be silent for minutes and a false alarm costs only one probe.
const defaultIdleWatchThreshold = 2 * time.Minute

// maxStreamBackoff caps the delay between event stream re-opens.
const maxStreamBackoff = 10 * time.Second

// healthyStreamAfter is how long a re-opened stream must stay open to end its
// loss; it exceeds agentclient's idle timeout, so the stream carried
// keepalives.
const healthyStreamAfter = 90 * time.Second

// Notices posted once when a run's event stream cannot be recovered.
const (
	workerLostNotice  = "The worker running this task was lost and the turn could not be recovered. Trigger the task again to retry."
	agentExitedNotice = "The agent server of this task stopped mid-turn and the turn could not be recovered. Trigger the task again to retry."
	workerLostKey     = "worker-lost"
	agentExitedKey    = "agent-exited"
)

// errStreamLost marks a run failed by failLostStream, which already posted
// its notice.
var errStreamLost = errors.New("orchestrator: event stream could not be recovered")

// errStreamRecovered reports that a silent stream's turn was recovered from
// session history and durably committed as finalizing.
var errStreamRecovered = errors.New("orchestrator: stream recovered from session history")

// turnState accumulates one provider turn; it is owned by one run goroutine.
type turnState struct {
	// FinalText is the turn's final answer, committed at turn_end.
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
	// Only a failed journal write is not retryable.
	subscribe := func(cursor string) (_ <-chan provider.Event, retryable bool, _ error) {
		events, err := sess.Events(sctx, cursor)
		if errors.Is(err, provider.ErrCursorAhead) {
			o.logger.Warn("event cursor is past the session's end; resetting it", "run", r.ID, "cursor", cursor)
			latest, lerr := sess.LatestEventID(sctx)
			if lerr != nil {
				return nil, true, fmt.Errorf("orchestrator: reset event cursor for run %q: %w", r.ID, lerr)
			}
			lastSeen, _ = parseEventSeq(latest)
			durableSeq = lastSeen
			turn.Cursor = latest
			if err := flush(sctx, true); err != nil {
				return nil, false, err
			}
			events, err = sess.Events(sctx, latest)
		}
		if err != nil {
			return nil, true, fmt.Errorf("orchestrator: subscribe to provider events for run %q: %w", r.ID, err)
		}
		return events, true, nil
	}

	// A lost stream is re-opened with capped backoff until the reconnect
	// window, counted from the loss, runs out; a new event closes the loss.
	var (
		events   <-chan provider.Event
		retry    <-chan time.Time
		lostAt   time.Time
		openedAt time.Time
		// agentDownSince is when the router first answered that the agent
		// server is unreachable while AX reported the task running; lastLoss
		// is the loss's latest cause.
		agentDownSince time.Time
		lastLoss       error
		backoff        = o.attachBackoff
	)
	workerLost := func(cause error) error {
		return o.failLostStream(ctx, r, workerLostNotice, workerLostKey, cause)
	}
	lose := func(cause error) error {
		if lostAt.IsZero() {
			lostAt, agentDownSince = time.Now(), time.Time{}
		}
		lastLoss = cause
		if time.Since(lostAt) >= o.streamReconnect {
			return workerLost(fmt.Errorf("no event stream for %s: %w", o.streamReconnect, cause))
		}
		events = nil
		retry = time.After(backoff)
		backoff = min(2*backoff, maxStreamBackoff)
		return nil
	}
	open := func() error {
		cursor := turn.Cursor
		if lastSeen > 0 {
			cursor = strconv.FormatInt(lastSeen, 10)
		}
		ch, retryable, err := subscribe(cursor)
		switch {
		case err == nil:
			events, openedAt = ch, time.Now()
			return nil
		case errors.Is(err, provider.ErrSessionGone):
			return workerLost(err)
		case !retryable, errors.Is(err, provider.ErrSessionClosed), sctx.Err() != nil:
			return joinStreamErr(err)
		}
		o.logger.Warn("provider event stream unavailable; retrying", "run", r.ID, "error", err)
		return lose(err)
	}
	// probe runs the idle probe; a session the agent server no longer has
	// cannot finish the turn.
	probe := func() error {
		err := o.probeIdleStream(sctx, r, sess, turn)
		if errors.Is(err, provider.ErrSessionGone) {
			return workerLost(err)
		}
		return err
	}
	if err := open(); err != nil {
		return err
	}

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
			if events != nil && time.Since(lastEventAt) >= o.idleWatch {
				if err := probe(); err != nil {
					return ignoreStreamRecovered(err)
				}
			}

		case <-retry:
			retry = nil
			// A router that cannot reach the agent server of a running task
			// means it exited: AX does not watch it, and the next run restarts
			// it. Any other failure, such as an unreachable router, gets the
			// whole window.
			switch t := o.lostStreamTask(sctx, r); {
			case isCrashedTask(t):
				return workerLost(errors.New("the task's sandbox crashed"))
			case !errors.Is(lastLoss, provider.ErrAgentUnreachable) || t.GetStatus().GetState() != v1.TaskState_TASK_STATE_WORKING:
				agentDownSince = time.Time{}
			case agentDownSince.IsZero():
				agentDownSince = time.Now()
			case time.Since(agentDownSince) >= o.agentServerGrace:
				return o.failLostStream(ctx, r, agentExitedNotice, agentExitedKey, lastLoss)
			}
			if err := open(); err != nil {
				return err
			}

		case ev, ok := <-events:
			if !ok {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if sctx.Err() != nil {
					return deadlineErr
				}
				// The stream closed (router restart, worker loss) while the
				// run is alive. The agent loop decides: idle means the turn
				// settled, busy or unreachable means re-open the stream.
				if err := probe(); err != nil {
					return ignoreStreamRecovered(err)
				}
				if time.Since(openedAt) >= healthyStreamAfter {
					lostAt, backoff = time.Time{}, o.attachBackoff
				}
				if err := lose(errors.New("event stream ended before turn completion")); err != nil {
					return err
				}
				continue
			}
			lastEventAt = time.Now()

			seq, valid := parseEventSeq(ev.ID)
			if valid && seq <= lastSeen && ev.Kind != provider.EventError {
				continue
			}
			// Only progress, not a replay, closes a loss.
			lostAt, backoff = time.Time{}, o.attachBackoff
			if valid && seq > lastSeen {
				lastSeen = seq
			}
			o.observeEventLag(ev)

			switch ev.Kind {
			case provider.EventMessagePart:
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
				// Commit the terminal cursor, status, final text and usage in
				// one write: a crash after it leaves a finalizing run for
				// reconciliation, a crash before it replays turn_end, so the
				// usage is journaled at most once.
				terminal := ev.ID
				turn.FinalText = ev.Text
				// An older agent server leaves turn_end's text empty.
				if turn.FinalText == "" {
					if missed, err := o.missedTurnText(sctx, sess); err != nil {
						o.logger.Warn("history read for an empty turn_end failed; completing without text", "run", r.ID, "error", err)
					} else {
						turn.FinalText = missed
					}
				}
				// A follow-up turn without text keeps the completed turn's answer.
				if turn.FinalText == "" && r.TurnCompleted {
					turn.FinalText = r.FinalText
				}
				var usage []provider.Usage
				fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
				werr := o.store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
					rr.Status = statusFinalizing
					if terminal != "" {
						rr.EventCursor = terminal
					}
					rr.FinalText = turn.FinalText
					rr.TurnCompleted = true
					rr.Usage = append(rr.Usage, ev.Usage...)
					usage = rr.Usage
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
				r.Status, r.FinalText, r.TurnCompleted, r.Usage = statusFinalizing, turn.FinalText, true, usage
				return nil

			case provider.EventError:
				var postErr error
				if !ev.Cancelled {
					postErr = o.postEventTranscript(sctx, r, ev, "error")
				}
				// The turn already failed; a lost usage write must not change how.
				if err := o.journalTerminalUsage(ctx, r, ev); err != nil {
					o.logger.Warn("journal usage of a failed turn failed", "run", r.ID, "error", err)
				} else {
					turn.Cursor, persisted = maxCursor(turn.Cursor, r.EventCursor), r.EventCursor
				}
				// An interrupted turn is a cancellation, not a failure.
				if ev.Cancelled {
					return o.handleInterruptedTurn(sctx, r, sess)
				}
				err := fmt.Errorf("orchestrator: provider error for run %q: %s", r.ID, ev.Text)
				if postErr != nil {
					return errors.Join(err, joinStreamErr(postErr))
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

// journalTerminalUsage appends a terminal event's usage to the run in the
// write that moves the cursor onto it; an event at or below the journaled
// cursor was already counted, so a replay never counts it twice.
func (o *Orchestrator) journalTerminalUsage(ctx context.Context, r *journal.Run, ev provider.Event) error {
	seq, valid := parseEventSeq(ev.ID)
	var usage []provider.Usage
	cursor := r.EventCursor
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer cancel()
	if err := o.store.UpdateRun(fctx, r.ID, func(rr *journal.Run) error {
		usage, cursor = rr.Usage, rr.EventCursor
		if valid && seq <= cursorSeq(rr.EventCursor) {
			return nil
		}
		rr.Usage = append(rr.Usage, ev.Usage...)
		if valid {
			rr.EventCursor = ev.ID
		}
		usage, cursor = rr.Usage, rr.EventCursor
		return nil
	}); err != nil {
		return fmt.Errorf("orchestrator: journal usage of run %q: %w", r.ID, err)
	}
	r.Usage, r.EventCursor = usage, cursor
	return nil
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
		o.logger.Warn("provider event stream silent while the agent loop is idle; recovering the turn", "run", r.ID)
		if err := o.persistRecoveredTurn(ctx, r, sess, turn); err != nil {
			return err
		}
		return errStreamRecovered
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, provider.ErrSessionClosed):
		return nil
	case errors.Is(err, provider.ErrSessionGone):
		return err
	default:
		o.logger.Debug("idle-stream probe failed; retrying on the next tick", "run", r.ID, "error", err)
		return nil
	}
}

// failLostStream posts notice once and returns the run's errStreamLost
// failure for the caller to mark and report.
func (o *Orchestrator) failLostStream(ctx context.Context, r *journal.Run, notice, key string, cause error) error {
	nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorFlushTimeout)
	defer cancel()
	if err := o.postRunNotice(nctx, r, "error", notice, key); err != nil {
		o.logger.Warn("post lost-stream notice failed", "run", r.ID, "error", err)
	}
	return fmt.Errorf("%w for run %q: %w", errStreamLost, r.ID, cause)
}

// lostStreamTask returns the run's AX task, or nil when it cannot be read.
func (o *Orchestrator) lostStreamTask(ctx context.Context, r *journal.Run) *v1.Task {
	if r.ActorName == "" {
		return nil
	}
	gctx, cancel := context.WithTimeout(ctx, statusPollTimeout)
	defer cancel()
	t, err := o.ax.GetTask(gctx, o.axAtespace(), r.ActorName)
	if err != nil {
		return nil
	}
	return t
}

// postEventTranscript posts one event as a Multica transcript message, with
// bounded retries. The idempotency key is the task, provider session and
// durable event ID, so a replay or retry never duplicates a message.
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
	// The daemon requires a seq; the durable event sequence keeps order.
	if seq, ok := parseEventSeq(ev.ID); ok {
		msg.Seq = int(seq)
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

// cursorSeq is a cursor's sequence, 0 when it is not a valid event ID.
func cursorSeq(cursor string) int64 {
	seq, _ := parseEventSeq(cursor)
	return seq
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
