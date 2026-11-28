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
	"github.com/fayusohenson/multica-ax/internal/prompt"
)

// assignedToAgent reports whether the issue is assigned to the task's own
// agent; a squad member or mentioned agent leaves status to the assignee.
func assignedToAgent(task multicaclient.Task) bool {
	return task.AssignedToAgent()
}

// onStart applies the run's surface semantics before the turn: a todo or
// backlog issue moves to in_progress.
func (o *Orchestrator) onStart(ctx context.Context, r *journal.Run, task multicaclient.Task) error {
	if !kindOf(r.Kind).ownsIssue || !assignedToAgent(task) || task.ProjectWorkflow != "" {
		return nil
	}
	if task.IssueStatus != multicaclient.IssueTodo && task.IssueStatus != multicaclient.IssueBacklog {
		return nil
	}
	if err := o.multica.SetIssueStatus(ctx, task, multicaclient.IssueInProgress, r.IssueRevision); err != nil {
		// A revision conflict means someone else moved the issue first.
		if multicaclient.IsConflict(err) {
			return nil
		}
		return fmt.Errorf("orchestrator: move issue to %s for run %q: %w", multicaclient.IssueInProgress, r.ID, err)
	}
	// The write bumped the revision; refresh it so the finalize transition
	// passes the optimistic guard. On failure finalize sends the stale marker
	// and its 409 is treated as success.
	hydrated, err := o.multica.HydrateIssue(ctx, task)
	if err == nil {
		err = o.update(ctx, r, func(rr *journal.Run) error {
			rr.IssueRevision = hydrated.IssueRevision
			return nil
		})
	}
	if err != nil {
		o.logger.Warn("refresh issue revision after status transition failed; finalize may be rejected",
			"run", r.ID, "error", err)
	}
	return nil
}

// finalizeIssue moves the issue to in_review, never done. The server's
// revision guard rejects the move (409) after an intervening edit, which is
// not an error.
func (o *Orchestrator) finalizeIssue(ctx context.Context, r *journal.Run, task multicaclient.Task) error {
	// Workflow issues move only by step commands; a status outside the workflow is rejected.
	if r.IssueRevision == "" || !assignedToAgent(task) || task.ProjectWorkflow != "" {
		return nil
	}
	if err := o.multica.SetIssueStatus(ctx, task, multicaclient.IssueInReview, r.IssueRevision); err != nil && !multicaclient.IsConflict(err) {
		return fmt.Errorf("orchestrator: move issue to %s for run %q: %w", multicaclient.IssueInReview, r.ID, err)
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
	if strings.TrimSpace(finalText) == "" {
		reason := "leader ended its turn without a final message"
		return o.failSquadDelivery(ctx, r, task, reason, fmt.Errorf("orchestrator: squad run %q: %s", r.ID, reason))
	}
	eval, delegation, err := prompt.ParseLeaderTurn(finalText)
	if err != nil {
		return err
	}
	if eval.Reason == "" {
		eval.Reason = "Recorded by the multica-ax bridge (" + eval.Outcome + ")"
	}

	switch eval.Outcome {
	case multicaclient.OutcomeAction:
		triggered, err := o.multica.PostComment(ctx, task, delegation)
		if err != nil {
			return fmt.Errorf("orchestrator: post squad delegation for run %q: %w", r.ID, err)
		}
		if blocked := blockedDelegations(delegation, triggered); len(blocked) > 0 {
			reason := delegationBlockedReason(blocked)
			return o.failSquadDelivery(ctx, r, task, reason, errors.New(reason))
		}
	case multicaclient.OutcomeFailed:
		return o.failSquadDelivery(ctx, r, task, eval.Reason,
			fmt.Errorf("orchestrator: squad leader reported failure for run %q: %s", r.ID, eval.Reason))
	}
	if err := o.multica.RecordSquadEvaluation(ctx, task, eval); err != nil {
		return fmt.Errorf("orchestrator: record squad evaluation for run %q: %w", r.ID, err)
	}
	return nil
}

// failSquadDelivery records a failed evaluation and returns failure, joined
// with the record error if that failed too.
func (o *Orchestrator) failSquadDelivery(ctx context.Context, r *journal.Run, task multicaclient.Task, reason string, failure error) error {
	eval := multicaclient.Evaluation{Outcome: multicaclient.OutcomeFailed, Reason: reason}
	if err := o.multica.RecordSquadEvaluation(ctx, task, eval); err != nil {
		return errors.Join(failure, fmt.Errorf("orchestrator: record squad evaluation for run %q: %w", r.ID, err))
	}
	return failure
}

// definitivelyRefused reports whether err is a 4xx rejection that a retry
// cannot change; request timeout and rate limiting stay transient.
func definitivelyRefused(err error) bool {
	apiErr, ok := errors.AsType[*multicaclient.APIError](err)
	return ok && apiErr.Status >= 400 && apiErr.Status < 500 &&
		apiErr.Status != http.StatusRequestTimeout &&
		apiErr.Status != http.StatusTooManyRequests
}

var mentionLinkLine = regexp.MustCompile(`\[([^\]]*)\]\(mention://([^/)]+)/([^)]+)\)`)

// blockedDelegations renders the blocked trigger outcomes of a comment as
// "<label> (<reason_code>)".
func blockedDelegations(delegation string, outcomes []multicaclient.TriggerOutcome) []string {
	var blocked []string
	for _, to := range outcomes {
		if to.Status == multicaclient.TriggerBlocked {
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
