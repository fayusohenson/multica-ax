package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// Squad-leader evaluation outcomes.
const (
	outcomeAction   = "action"
	outcomeNoAction = "no_action"
	outcomeFailed   = "failed"
)

const (
	issueStatusTodo     = "todo"
	issueStatusBacklog  = "backlog"
	issueStatusProgress = "in_progress"
	issueStatusReview   = "in_review"
)

// onStart applies the run's surface semantics before the turn: a todo or
// backlog issue moves to in_progress. Chat and squad runs touch nothing.
func (o *Orchestrator) onStart(ctx context.Context, r *journal.Run, task multicaclient.Task) error {
	if r.Kind != journal.RunKindIssue {
		return nil
	}
	if task.IssueStatus != issueStatusTodo && task.IssueStatus != issueStatusBacklog {
		return nil
	}
	if err := o.multica.SetIssueStatus(ctx, task, issueStatusProgress, r.IssueRevision); err != nil {
		// A revision conflict means someone else moved the issue first.
		if isRevisionConflict(err) {
			return nil
		}
		return fmt.Errorf("orchestrator: move issue to %s for run %q: %w", issueStatusProgress, r.ID, err)
	}
	// The write bumped the revision; refresh it so the finalize transition
	// passes the optimistic guard. On failure finalize sends the stale marker
	// and its 409 is treated as success.
	if hydrated, err := o.multica.HydrateIssue(ctx, task); err == nil {
		r.IssueRevision = hydrated.IssueRevision
	} else {
		o.logger.Warn("re-hydrate issue after status transition failed; finalize may be rejected",
			"run", r.ID, "error", err)
	}
	return nil
}

// onFinalize applies the run's surface semantics after a successful turn.
func (o *Orchestrator) onFinalize(ctx context.Context, r *journal.Run, task multicaclient.Task, finalText string) error {
	switch r.Kind {
	case journal.RunKindIssue:
		return o.finalizeIssue(ctx, r, task)
	case journal.RunKindSquad:
		return o.finalizeSquad(ctx, r, task, finalText)
	}
	return nil
}

// finalizeIssue moves the issue to in_review, never done. The server's
// revision guard rejects the move (409) after an intervening edit, which is
// not an error.
func (o *Orchestrator) finalizeIssue(ctx context.Context, r *journal.Run, task multicaclient.Task) error {
	if r.IssueRevision == "" {
		return nil
	}
	if err := o.multica.SetIssueStatus(ctx, task, issueStatusReview, r.IssueRevision); err != nil && !isRevisionConflict(err) {
		return fmt.Errorf("orchestrator: move issue to %s for run %q: %w", issueStatusReview, r.ID, err)
	}
	return nil
}

// finalizeSquad delivers a squad leader's turn: it posts the delegation
// comment (which triggers the mentioned members) and records the evaluation.
// Neither endpoint deduplicates, so failures are returned and never replayed.
func (o *Orchestrator) finalizeSquad(ctx context.Context, r *journal.Run, task multicaclient.Task, finalText string) error {
	if task.IssueID == "" {
		return fmt.Errorf("orchestrator: squad run %q has no issue id to deliver to", r.ID)
	}
	eval, delegation, err := parseLeaderTurn(finalText)
	if err != nil {
		return err
	}
	if eval.Reason == "" {
		eval.Reason = "Recorded by the multica-ax bridge (" + eval.Outcome + ")"
	}

	switch eval.Outcome {
	case outcomeAction:
		triggered, err := o.multica.PostComment(ctx, task, delegation)
		if err != nil {
			return fmt.Errorf("orchestrator: post squad delegation for run %q: %w", r.ID, err)
		}
		if blocked := blockedDelegations(delegation, triggered); len(blocked) > 0 {
			reason := delegationBlockedReason(blocked)
			return o.failSquadDelivery(ctx, r, task, reason, errors.New(reason))
		}
	case outcomeFailed:
		return o.failSquadDelivery(ctx, r, task, eval.Reason,
			fmt.Errorf("orchestrator: squad leader reported failure for run %q: %s", r.ID, eval.Reason))
	}
	return o.recordEvaluation(ctx, r, task, eval)
}

func (o *Orchestrator) recordEvaluation(ctx context.Context, r *journal.Run, task multicaclient.Task, eval multicaclient.Evaluation) error {
	if err := o.multica.RecordSquadEvaluation(ctx, task, eval); err != nil {
		return fmt.Errorf("orchestrator: record squad evaluation for run %q: %w", r.ID, err)
	}
	return nil
}

// failSquadDelivery records a failed evaluation and returns failure, joined
// with the record error if that failed too.
func (o *Orchestrator) failSquadDelivery(ctx context.Context, r *journal.Run, task multicaclient.Task, reason string, failure error) error {
	eval := multicaclient.Evaluation{Outcome: outcomeFailed, Reason: reason}
	if err := o.recordEvaluation(ctx, r, task, eval); err != nil {
		return errors.Join(failure, err)
	}
	return failure
}

// isRevisionConflict reports whether err is the server's 409 revision guard.
func isRevisionConflict(err error) bool {
	apiErr, ok := errors.AsType[*multicaclient.APIError](err)
	return ok && apiErr.Status == http.StatusConflict
}

// definitivelyRefused reports whether err is a 4xx rejection that a retry
// cannot change; request timeout and rate limiting stay transient.
func definitivelyRefused(err error) bool {
	apiErr, ok := errors.AsType[*multicaclient.APIError](err)
	return ok && apiErr.Status >= 400 && apiErr.Status < 500 &&
		apiErr.Status != http.StatusRequestTimeout &&
		apiErr.Status != http.StatusTooManyRequests
}

// Squad leader turn grammar, matching the upstream parser: case-insensitive,
// leading whitespace allowed, Markdown emphasis tolerated.
var (
	leaderOutcomeLine = regexp.MustCompile(`(?im)^\s*\**OUTCOME\**\s*:\s*\**\s*(action|no_action|failed)\b.*$`)
	leaderReasonLine  = regexp.MustCompile(`(?im)^\s*\**REASON\**\s*:\s*\**\s*(.*)$`)
	mentionLinkLine   = regexp.MustCompile(`\[([^\]]*)\]\(mention://([^/)]+)/([^)]+)\)`)
)

var errDelegationCommentMissing = errors.New("the squad leader reported action without a delegation comment")

// parseLeaderTurn parses a squad leader's final message into the evaluation
// and the delegation comment. Without an OUTCOME line the whole text is an
// action delegation, as upstream does. A REASON line counts only when nothing
// but whitespace separates it from the OUTCOME line. no_action never carries a
// comment, and an action without one is an error.
func parseLeaderTurn(finalText string) (multicaclient.Evaluation, string, error) {
	m := leaderOutcomeLine.FindStringSubmatchIndex(finalText)
	if m == nil {
		delegation := strings.TrimSpace(finalText)
		if delegation == "" {
			return multicaclient.Evaluation{Outcome: outcomeAction}, "", errDelegationCommentMissing
		}
		return multicaclient.Evaluation{Outcome: outcomeAction}, delegation, nil
	}

	eval := multicaclient.Evaluation{Outcome: strings.ToLower(finalText[m[2]:m[3]])}
	rest := finalText[m[1]:]
	afterOutcome := strings.TrimLeft(rest, " \t\r\n")
	if rm := leaderReasonLine.FindStringSubmatchIndex(afterOutcome); rm != nil && rm[0] == 0 {
		eval.Reason = strings.TrimSpace(strings.Trim(strings.TrimSpace(afterOutcome[rm[2]:rm[3]]), "*"))
		rest = afterOutcome[rm[1]:]
	}

	delegation := strings.TrimSpace(rest)
	if eval.Outcome == outcomeNoAction {
		delegation = ""
	}
	if eval.Outcome == outcomeAction && delegation == "" {
		return eval, "", errDelegationCommentMissing
	}
	return eval, delegation, nil
}

// blockedDelegations renders the blocked trigger outcomes of a comment as
// "<label> (<reason_code>)".
func blockedDelegations(delegation string, outcomes []multicaclient.TriggerOutcome) []string {
	var blocked []string
	for _, to := range outcomes {
		if to.Status == "blocked" {
			blocked = append(blocked, triggerLabel(delegation, to)+" ("+to.ReasonCode+")")
		}
	}
	return blocked
}

// triggerLabel prefers the mention's visible label when the delegation links
// the target, and falls back to the raw target ID.
func triggerLabel(delegation string, to multicaclient.TriggerOutcome) string {
	for _, m := range mentionLinkLine.FindAllStringSubmatch(delegation, -1) {
		visible, targetType, targetID := strings.TrimSpace(m[1]), m[2], m[3]
		if targetID != to.TargetID || visible == "" {
			continue
		}
		if to.TargetType != "" && targetType != to.TargetType {
			continue
		}
		return visible + " [" + to.TargetID + "]"
	}
	if to.TargetID != "" {
		return to.TargetID
	}
	return to.TargetType
}

// delegationBlockedReason warns against repeating a partly blocked delegation:
// the members that were triggered are already running.
func delegationBlockedReason(blocked []string) string {
	return "squad delegation blocked for " + strings.Join(blocked, ", ") +
		"; other targets may already be running, so do not repeat the delegation"
}
