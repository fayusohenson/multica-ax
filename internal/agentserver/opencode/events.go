package opencode

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentserver/cli"
)

// Event type strings of the pinned OpenCode V2 release. Every reference to an
// event name goes through these constants (enforced by a test).
const (
	eventTextEnded      = "session.text.ended"
	eventReasoningEnded = "session.reasoning.ended"
	// eventToolInputStarted is the only durable event that names the tool;
	// later tool events carry just the call ID.
	eventToolInputStarted     = "session.tool.input.started"
	eventToolCalled           = "session.tool.called"
	eventToolSuccess          = "session.tool.success"
	eventToolFailed           = "session.tool.failed"
	eventExecutionSucceeded   = "session.execution.succeeded"
	eventExecutionFailed      = "session.execution.failed"
	eventExecutionInterrupted = "session.execution.interrupted"
	eventPermissionAsked      = "permission.asked"
)

// eventEnvelope is the common event envelope.
type eventEnvelope struct {
	Created int64           `json:"created"`
	Type    string          `json:"type"`
	Data    json.RawMessage `json:"data"`

	raw []byte
}

func parseEnvelope(payload []byte) (eventEnvelope, error) {
	var envelope eventEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return eventEnvelope{}, err
	}
	envelope.raw = payload
	return envelope, nil
}

// mapEnvelope maps an envelope to an agentapi event. Unknown types return
// ok=false. A known type with malformed data is an error, so the stream stops
// loudly rather than silently truncating the transcript.
func mapEnvelope(envelope eventEnvelope) (agentapi.Event, bool, error) {
	event := agentapi.Event{
		Time: time.UnixMilli(envelope.Created),
		Raw:  append(json.RawMessage(nil), envelope.raw...),
	}
	decode := func(v any) error { return json.Unmarshal(envelope.Data, v) }

	switch envelope.Type {
	case eventTextEnded, eventReasoningEnded:
		var data struct {
			Text string `json:"text"`
		}
		if err := decode(&data); err != nil {
			return agentapi.Event{}, false, err
		}
		event.Kind = agentapi.EventMessagePart
		if envelope.Type == eventReasoningEnded {
			event.Kind = agentapi.EventThinking
		}
		event.Text = data.Text

	case eventToolCalled:
		var data struct {
			ID    string          `json:"id"`
			Input json.RawMessage `json:"input"`
		}
		if err := decode(&data); err != nil {
			return agentapi.Event{}, false, err
		}
		event.Kind = agentapi.EventToolCall
		event.CallID = data.ID
		if json.Valid(data.Input) {
			event.Input = data.Input
		}
		event.Text = cli.CompactJSON(data.Input)

	case eventToolSuccess:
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
		if err := decode(&data); err != nil {
			return agentapi.Event{}, false, err
		}
		var text strings.Builder
		sawText := false
		for _, block := range data.Content {
			switch block.Type {
			case "text":
				sawText = true
				text.WriteString(block.Text)
			case "file":
				if strings.TrimSpace(block.URI) != "" {
					event.Files = append(event.Files, agentapi.File{URI: block.URI, MIME: block.MIME, Name: block.Name})
				}
			}
		}
		event.Kind = agentapi.EventToolResult
		event.CallID = data.ID
		event.Text = text.String()
		if !sawText {
			event.Text = cli.CompactJSON(envelope.Data)
		}

	case eventToolFailed, eventExecutionFailed:
		var data struct {
			ID    string `json:"id"`
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := decode(&data); err != nil {
			return agentapi.Event{}, false, err
		}
		if envelope.Type == eventToolFailed {
			event.Kind = agentapi.EventToolResult
			event.CallID = data.ID
		} else {
			event.Kind = agentapi.EventError
		}
		event.Text = data.Error.Message

	case eventExecutionSucceeded:
		event.Kind = agentapi.EventTurnEnd

	case eventExecutionInterrupted:
		var data struct {
			Reason string `json:"reason"`
		}
		if err := decode(&data); err != nil {
			return agentapi.Event{}, false, err
		}
		// A cancellation, not a failure: the orchestrator suspends instead of
		// failing the run.
		event.Kind = agentapi.EventError
		event.Text = data.Reason
		event.Cancelled = true

	case eventPermissionAsked:
		var data struct {
			Action    string   `json:"action"`
			Resources []string `json:"resources"`
		}
		if err := decode(&data); err != nil {
			return agentapi.Event{}, false, err
		}
		event.Kind = agentapi.EventPermission
		event.Text = strings.TrimSpace(data.Action + " " + strings.Join(data.Resources, ", "))

	default:
		return agentapi.Event{}, false, nil
	}
	return event, true, nil
}

func dataSessionID(envelope eventEnvelope) string {
	var data struct {
		SessionID string `json:"sessionID"`
	}
	_ = json.Unmarshal(envelope.Data, &data)
	return data.SessionID
}
