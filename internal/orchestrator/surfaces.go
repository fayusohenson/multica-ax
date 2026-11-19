package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
)

// Outcome is the terminal result of one turn, as observed from the provider
// stream. finalize builds it from a successful turn; reconciliation
// rebuilds it from the durable journal record.
type Outcome struct {
	// Success reports that the turn ended with a completed assistant reply
	// (as opposed to a failure or cancellation).
	Success bool
	// StopReason is the provider stop reason ("end_turn", "failed", ...).
	StopReason string
	// FinalText is the assistant text assembled from the turn's message parts.
	FinalText string
}

// Squad-leader evaluation outcomes.
const (
	outcomeAction   = "action"
	outcomeNoAction = "no_action"
	outcomeFailed   = "failed"
)

// Issue statuses that must be advanced to in_progress when a run starts.
const (
	issueStatusTodo     = "todo"
	issueStatusBacklog  = "backlog"
	issueStatusProgress = "in_progress"
	issueStatusReview   = "in_review"
)

// onStart applies the run's surface semantics before the turn is submitted.
// Only issue runs touch Multica: a todo/backlog issue moves to in_progress with
// the run's durable revision marker. Chat and squad runs do nothing (a squad
// leader never changes issue status).
func (o *Orchestrator) onStart(ctx context.Context, r *journal.Run, task multicaclient.Task) error {
	if r.Kind != journal.RunKindIssue {
		return nil
	}
	switch task.IssueStatus {
	case issueStatusTodo, issueStatusBacklog:
		// A transition is needed, so an empty revision marker is a hard error:
		// the client refuses it rather than sending an unguarded write.
		if err := o.Multica.SetIssueStatus(ctx, task, issueStatusProgress, r.IssueRevision); err != nil {
			if isRevisionConflict(err) {
				// Another actor moved the issue first; that is success for us.
				return nil
			}
			return fmt.Errorf("orchestrator: move issue to %s for run %q: %w", issueStatusProgress, r.ID, err)
		}
		// The status write bumps the issue revision. Refresh the marker so the
		// finalize transition is not rejected by the optimistic guard. A failed
		// re-read is non-fatal: finalize then sends the stale marker and the
		// server's 409 is already treated as success.
		if hydrated, _, err := o.Multica.HydrateIssue(ctx, task); err == nil {
			r.IssueRevision = hydrated.IssueRevision
		} else {
			o.logger.Warn("re-hydrate issue after status transition failed; finalize may be rejected",
				"run", r.ID, "error", err)
		}
	}
	return nil
}

// onFinalize applies the run's surface semantics after a turn. The run is only
// finalized for a successful turn; failed and cancelled runs never advance an
// issue and never deliver squad output.
func (o *Orchestrator) onFinalize(ctx context.Context, r *journal.Run, task multicaclient.Task, outcome Outcome) error {
	switch r.Kind {
	case journal.RunKindIssue:
		return o.finalizeIssue(ctx, r, task, outcome)
	case journal.RunKindChat:
		return nil
	case journal.RunKindSquad:
		return o.finalizeSquad(ctx, r, task, outcome)
	default:
		return nil
	}
}

// finalizeIssue moves a successfully completed issue run to in_review. It is
// deliberately "in_review", never "done": the server enforces the revision
// guard, so an intervening edit or reassignment (409) blocks the transition and
// is not an error here.
func (o *Orchestrator) finalizeIssue(ctx context.Context, r *journal.Run, task multicaclient.Task, outcome Outcome) error {
	if !outcome.Success || r.IssueRevision == "" {
		return nil
	}
	if err := o.Multica.SetIssueStatus(ctx, task, issueStatusReview, r.IssueRevision); err != nil {
		if isRevisionConflict(err) {
			return nil
		}
		return fmt.Errorf("orchestrator: move issue to %s for run %q: %w", issueStatusReview, r.ID, err)
	}
	return nil
}

// finalizeSquad delivers a squad leader's turn: it parses the OUTCOME/REASON
// header, posts the delegation comment (which triggers mentioned members) and
// records the evaluation with the task-scoped credential. It never changes the
// issue status.
//
// Neither endpoint deduplicates an ambiguous response, so delivery failures are
// returned and never replayed automatically.
func (o *Orchestrator) finalizeSquad(ctx context.Context, r *journal.Run, task multicaclient.Task, outcome Outcome) error {
	if !outcome.Success {
		// Reconciliation safety: a failed or cancelled turn must never
		// deliver a delegation comment or record an evaluation.
		return nil
	}
	if task.IssueID == "" {
		return fmt.Errorf("orchestrator: squad run %q has no issue id to deliver to", r.ID)
	}

	eval, delegation, err := ParseLeaderTurn(outcome.FinalText)
	if err != nil {
		return err
	}

	switch eval.Outcome {
	case outcomeNoAction:
		if eval.Reason == "" {
			eval.Reason = defaultEvaluationReason(outcomeNoAction)
		}
		return o.recordEvaluation(ctx, r, task, eval)

	case outcomeAction:
		triggered, err := o.Multica.PostComment(ctx, task, delegation)
		if err != nil {
			return fmt.Errorf("orchestrator: post squad delegation for run %q: %w", r.ID, err)
		}
		if blocked := blockedDelegations(delegation, triggered); len(blocked) > 0 {
			reason := delegationBlockedReason(blocked)
			return o.failSquadDelivery(ctx, r, task, reason,
				errors.New(reason))
		}
		if eval.Reason == "" {
			eval.Reason = defaultEvaluationReason(outcomeAction)
		}
		return o.recordEvaluation(ctx, r, task, eval)

	case outcomeFailed:
		if eval.Reason == "" {
			eval.Reason = defaultEvaluationReason(outcomeFailed)
		}
		return o.failSquadDelivery(ctx, r, task, eval.Reason,
			fmt.Errorf("orchestrator: squad leader reported failure for run %q: %s", r.ID, eval.Reason))
	}
	return nil
}

func (o *Orchestrator) recordEvaluation(ctx context.Context, r *journal.Run, task multicaclient.Task, eval multicaclient.Evaluation) error {
	if err := o.Multica.RecordSquadEvaluation(ctx, task, eval); err != nil {
		return fmt.Errorf("orchestrator: record squad evaluation for run %q: %w", r.ID, err)
	}
	return nil
}

// failSquadDelivery records the failed evaluation and returns the failure. A
// failed record is joined with the delivery failure so the run's error still
// names the original reason.
func (o *Orchestrator) failSquadDelivery(ctx context.Context, r *journal.Run, task multicaclient.Task, reason string, failure error) error {
	eval := multicaclient.Evaluation{Outcome: outcomeFailed, Reason: reason}
	if err := o.recordEvaluation(ctx, r, task, eval); err != nil {
		return errors.Join(failure, err)
	}
	return failure
}

// defaultEvaluationReason is the bridge-authored reason used when the leader's
// turn carried no REASON line.
func defaultEvaluationReason(outcome string) string {
	return "Recorded by the multica-substrate bridge (" + outcome + ")"
}

// isRevisionConflict reports whether err is the server's HTTP 409 revision
// guard (an intervening issue edit or reassignment).
func isRevisionConflict(err error) bool {
	var apiErr *multicaclient.APIError
	return errors.As(err, &apiErr) && apiErr.Status == http.StatusConflict
}

// definitivelyRefused reports whether err is a definitive 4xx rejection from
// Multica: the server saw the request and refused it, so a retry or replay
// cannot succeed either. Request timeout and rate limiting stay transient.
// Uploads use it to never replay an ambiguous write; the reconcile finalize
// paths use it to recognize a completion the server already ended.
func definitivelyRefused(err error) bool {
	var apiErr *multicaclient.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.Status >= 400 && apiErr.Status < 500 &&
		apiErr.Status != http.StatusRequestTimeout &&
		apiErr.Status != http.StatusTooManyRequests
}

// Squad leader turn grammar, copied from the pinned upstream parser:
// case-insensitive, leading whitespace allowed, Markdown emphasis tolerated
// around labels and values.
var (
	leaderOutcomeLine = regexp.MustCompile(`(?im)^\s*\**OUTCOME\**\s*:\s*\**\s*(action|no_action|failed)\b.*$`)
	leaderReasonLine  = regexp.MustCompile(`(?im)^\s*\**REASON\**\s*:\s*\**\s*(.*)$`)
	mentionLinkLine   = regexp.MustCompile(`\[([^\]]*)\]\(mention://([^/)]+)/([^)]+)\)`)
)

// errDelegationCommentMissing is the upstream failure text for an action turn
// with no comment body.
var errDelegationCommentMissing = errors.New("the squad leader reported action without a delegation comment")

// ParseLeaderTurn parses a squad leader's final message into the evaluation and
// the delegation comment.
//
// A missing OUTCOME line is not an error (R22, upstream parity): the whole text
// becomes an action whose comment is that same text. Only an action with an
// empty comment is an error. A REASON line is recognized only when it
// immediately follows the OUTCOME line (whitespace alone between them); the
// comment is everything after the header, trimmed, and is forced empty for
// no_action.
func ParseLeaderTurn(finalText string) (multicaclient.Evaluation, string, error) {
	m := leaderOutcomeLine.FindStringSubmatchIndex(finalText)
	if m == nil {
		// No header: treat the whole output as a delegation (R22).
		delegation := strings.TrimSpace(finalText)
		if delegation == "" {
			return multicaclient.Evaluation{Outcome: outcomeAction}, "", errDelegationCommentMissing
		}
		return multicaclient.Evaluation{Outcome: outcomeAction}, delegation, nil
	}

	eval := multicaclient.Evaluation{Outcome: strings.ToLower(finalText[m[2]:m[3]])}
	rest := finalText[m[1]:]

	// A REASON line belongs to the header only when nothing but whitespace
	// separates it from the OUTCOME line.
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

// blockedDelegations renders the blocked entries of a comment's trigger
// outcomes as "<label> (<reason_code>)".
func blockedDelegations(delegation string, outcomes []multicaclient.TriggerOutcome) []string {
	var blocked []string
	for _, to := range outcomes {
		if to.Status != "blocked" {
			continue
		}
		blocked = append(blocked, triggerLabel(delegation, to)+" ("+to.ReasonCode+")")
	}
	return blocked
}

// triggerLabel prefers the mention's visible label when the delegation text
// links the target; otherwise it uses the raw target ID.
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

// delegationBlockedReason is the failure text for a partly blocked delegation.
// It tells the operator not to repeat the delegation: the successfully
// triggered members are already running.
func delegationBlockedReason(blocked []string) string {
	return "squad delegation blocked for " + strings.Join(blocked, ", ") +
		"; other targets may already be running, so do not repeat the delegation"
}
