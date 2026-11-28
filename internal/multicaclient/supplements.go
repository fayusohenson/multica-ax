package multicaclient

import (
	"context"
	"net/http"
	"net/url"
)

// Supplement capabilities: supplementCapability is negotiated at task start,
// supplementAuthorCapability is offered on each claim.
const (
	supplementCapability       = "task-supplement-v1"
	supplementAuthorCapability = "task-supplement-author-v1"
)

// Supplement delivery failure reasons for AckSupplement.
const (
	SupplementTimeout          = "timeout"
	SupplementTurnEnded        = "turn_ended"
	SupplementProviderRejected = "provider_rejected"
)

// Supplement is a follow-up comment (or chat message) added to a running task.
type Supplement struct {
	CommentID string `json:"comment_id"`
	// AuthorType is "member" or "agent".
	AuthorType string `json:"author_type"`
	AuthorName string `json:"author_name"`
	Content    string `json:"content"`
}

// IsSupplementsUnavailable reports whether err is an HTTP 404 or 412: the
// server lacks the supplement endpoint or the run did not negotiate it.
func IsSupplementsUnavailable(err error) bool {
	switch apiStatus(err) {
	case http.StatusNotFound, http.StatusPreconditionFailed:
		return true
	}
	return false
}

func supplementsPath(task Task) string {
	return "/api/daemon/tasks/" + url.PathEscape(task.TaskID) + "/supplements"
}

// ClaimSupplement claims the task's next pending supplement; it returns nil,
// nil when none is pending.
func (c *client) ClaimSupplement(ctx context.Context, task Task) (*Supplement, error) {
	var s Supplement
	body := map[string]any{"capabilities": []string{supplementAuthorCapability}}
	if err := c.do(ctx, http.MethodPost, supplementsPath(task)+"/claim", "", body, &s); err != nil {
		return nil, err
	}
	if s.CommentID == "" {
		return nil, nil
	}
	return &s, nil
}

// AckSupplement reports a claimed supplement's delivery; reason is one of the
// Supplement* reasons and is sent only when delivered is false. A 409 means
// it is no longer deliverable.
func (c *client) AckSupplement(ctx context.Context, task Task, commentID string, delivered bool, reason string) error {
	body := map[string]any{"delivered": delivered}
	if !delivered {
		body["error"] = reason
	}
	return c.do(ctx, http.MethodPost, supplementsPath(task)+"/"+url.PathEscape(commentID)+"/ack", "", body, nil)
}
