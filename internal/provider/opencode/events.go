package opencode

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// Event type strings emitted by the pinned OpenCode V2 release. These are the
// only event names the provider knows; all mapping and comparisons use these
// constants.
const (
	// EventTextEnded is a completed assistant text part.
	EventTextEnded = "session.text.ended"
	// EventReasoningEnded is a completed assistant reasoning part. Durable in
	// the pinned OpenCode V2 release; it is the thinking trace the transcript
	// posts as a "thinking" message.
	EventReasoningEnded = "session.reasoning.ended"
	// EventToolInputStarted opens a tool invocation and is the only durable
	// event that carries the tool NAME. The session remembers name by call id
	// so the later called/succeeded/failed transcripts can carry it, exactly
	// like Multica's own daemon tool messages.
	EventToolInputStarted = "session.tool.input.started"
	// EventToolCalled starts a tool invocation. It carries the tool-call ID and
	// input, but not the tool name.
	EventToolCalled = "session.tool.called"
	// EventToolSuccess is a successful terminal tool result.
	EventToolSuccess = "session.tool.success"
	// EventToolFailed is a failed terminal tool result.
	EventToolFailed = "session.tool.failed"
	// EventExecutionSucceeded is the terminal durable event of a successful turn.
	EventExecutionSucceeded = "session.execution.succeeded"
	// EventExecutionFailed is the terminal durable event of a failed turn.
	EventExecutionFailed = "session.execution.failed"
	// EventExecutionInterrupted is the terminal durable event of an interrupted turn.
	EventExecutionInterrupted = "session.execution.interrupted"
	// EventPermissionAsked is an ephemeral permission request. It never appears
	// on the durable session log; the mapping exists for contract completeness.
	EventPermissionAsked = "permission.asked"
	// EventLogSynced is the replay-to-live marker on the durable session log.
	EventLogSynced = "log.synced"
)

// eventEnvelope is the common session-log envelope. The durable block is
// absent on ephemeral events, and the raw payload is retained for Event.Raw.
type eventEnvelope struct {
	ID      string          `json:"id"`
	Created int64           `json:"created"`
	Type    string          `json:"type"`
	Durable *durableBody    `json:"durable"`
	Data    json.RawMessage `json:"data"`

	raw []byte
}

// durableBody is the per-aggregate sequence envelope.
type durableBody struct {
	AggregateID string `json:"aggregateID"`
	Seq         int64  `json:"seq"`
	Version     int    `json:"version"`
}

func parseEnvelope(payload []byte) (eventEnvelope, error) {
	var envelope eventEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return eventEnvelope{}, err
	}
	envelope.raw = payload
	return envelope, nil
}

// mapEnvelope maps a parsed envelope for the stream reader. Unknown types
// return ok=false (skipped); a known type with malformed data returns an
// error so the stream stops with an error event instead of truncating the
// transcript.
func mapEnvelope(sseType string, envelope eventEnvelope) (provider.Event, bool, error) {
	if sseType == "" {
		sseType = envelope.Type
	}
	event := provider.Event{
		ID:        eventID(envelope),
		Timestamp: time.UnixMilli(envelope.Created),
		Raw:       append([]byte(nil), envelope.raw...),
	}

	switch sseType {
	case EventTextEnded:
		var data struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		event.Kind = provider.EventMessagePart
		event.Text = data.Text
		return event, true, nil

	case EventReasoningEnded:
		var data struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		event.Kind = provider.EventThinking
		event.Text = data.Text
		return event, true, nil

	case EventToolCalled:
		var data struct {
			ID    string          `json:"id"`
			Input json.RawMessage `json:"input"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		event.Kind = provider.EventToolCall
		event.CallID = data.ID
		// The structured input rides along (Multica's own daemon posts the
		// decoded map on tool_use); the compact JSON stays as the
		// human-readable fallback for consumers that render text only.
		var input map[string]any
		if len(data.Input) > 0 && json.Unmarshal(data.Input, &input) == nil {
			event.Input = input
		}
		event.Text = compactJSON(data.Input)
		return event, true, nil

	case EventToolSuccess:
		var data struct {
			ID      string `json:"id"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
				URI  string `json:"uri"`
				MIME string `json:"mime"`
				Name string `json:"name"`
			} `json:"content"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		var text strings.Builder
		sawText := false
		var files []provider.FileRef
		for _, block := range data.Content {
			switch block.Type {
			case "text":
				sawText = true
				text.WriteString(block.Text)
			case "file":
				if strings.TrimSpace(block.URI) == "" {
					continue
				}
				files = append(files, provider.FileRef{
					URI: block.URI, MIME: block.MIME, Name: block.Name,
				})
			}
		}
		event.Kind = provider.EventToolResult
		event.CallID = data.ID
		event.Files = files
		event.Text = text.String()
		// The compact JSON fallback exists only for a result with no text
		// block; file blocks keep their own typed representation.
		if !sawText {
			event.Text = compactJSON(envelope.Data)
		}
		return event, true, nil

	case EventToolFailed, EventExecutionFailed:
		var data struct {
			ID    string `json:"id"`
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		// Both failure shapes carry error.message; a tool failure is a tool
		// result, a turn failure is a terminal run error.
		if sseType == EventToolFailed {
			event.Kind = provider.EventToolResult
			event.CallID = data.ID
		} else {
			event.Kind = provider.EventError
		}
		event.Text = data.Error.Message
		return event, true, nil

	case EventExecutionSucceeded:
		event.Kind = provider.EventTurnEnd
		return event, true, nil

	// An interrupted turn is a cancellation, not a run failure. It stays an
	// EventError (the provider interface has one terminal-failure kind) but
	// carries Cancelled so the orchestrator can abort and suspend instead of
	// failing the run.
	case EventExecutionInterrupted:
		var data struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		event.Kind = provider.EventError
		event.Text = data.Reason
		event.Cancelled = true
		return event, true, nil

	case EventPermissionAsked:
		var data struct {
			Action    string   `json:"action"`
			Resources []string `json:"resources"`
		}
		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return provider.Event{}, false, err
		}
		event.Kind = provider.EventPermission
		event.Text = strings.TrimSpace(data.Action + " " + strings.Join(data.Resources, ", "))
		return event, true, nil

	default:
		return provider.Event{}, false, nil
	}
}

// eventID is the durable sequence rendered as a decimal string, so it can be
// fed back as the exclusive `after` cursor. Ephemeral events have no sequence;
// they fall back to the opaque envelope ID and never appear on the awaitable
// session log.
func eventID(envelope eventEnvelope) string {
	if envelope.Durable != nil {
		return strconv.FormatInt(envelope.Durable.Seq, 10)
	}
	return envelope.ID
}

// dataSessionID reads the session ID every mapped session event carries.
func dataSessionID(envelope eventEnvelope) string {
	var data struct {
		SessionID string `json:"sessionID"`
	}
	_ = json.Unmarshal(envelope.Data, &data)
	return data.SessionID
}

// compactJSON renders raw JSON on one line, falling back to the trimmed input
// when it is not valid JSON.
func compactJSON(raw []byte) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return strings.TrimSpace(string(raw))
	}
	return buf.String()
}
