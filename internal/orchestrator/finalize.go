package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// errNotCompleted wraps a failed CompleteTask.
var errNotCompleted = errors.New("orchestrator: complete task")

// restartIssueNotice explains why a recovered issue run did not reach
// in_review: the transition needs the task credential a restart lost.
const restartIssueNotice = "issue status was not advanced to in_review after a bridge restart"

// failSquadRestart fails a recovered squad run instead of posting its
// delegation comment or evaluation: neither endpoint deduplicates an
// ambiguous response.
var failSquadRestart = failure{
	reason: "squad run could not be delivered after a bridge restart",
	notice: "squad run failed after a bridge restart; no delegation comment or evaluation was posted",
	key:    "restart-squad",
}

// finalize finishes a committed turn: the kind's surface semantics, chat
// artifact delivery, the usage report, CompleteTask, the done mark and the
// task suspend. The outcome was committed durably with the turn, so a
// restart can finish a finalizing run without replaying non-idempotent
// surface writes.
//
// live is false for a run recovered after a restart, which has no task
// credential: chat artifacts degrade to notices, an issue is completed
// without advancing its status, and a squad run fails. A CompleteTask
// failure wraps errNotCompleted.
func (o *Orchestrator) finalize(ctx context.Context, r *journal.Run, task multicaclient.Task, sess Session, turn *turnState, live bool) error {
	k := kindOf(r.Kind)
	switch {
	case !live && k.delegates:
		return o.failRecovered(ctx, r, failSquadRestart, nil)
	case live && k.ownsIssue:
		if err := o.finalizeIssue(ctx, r, task); err != nil {
			return err
		}
	case live && k.delegates:
		if err := o.finalizeSquad(ctx, r, task, turn.FinalText); err != nil {
			return err
		}
	}

	output := turn.FinalText
	if k.artifacts && len(turn.Files) > 0 {
		delivered, err := o.deliverArtifacts(ctx, r, task, sess, turn.FinalText, turn.Files)
		if err != nil {
			return err
		}
		output = delivered
	}

	o.reportUsage(ctx, r)
	if err := o.multica.CompleteTask(ctx, task, output); err != nil {
		return fmt.Errorf("%w %q: %w", errNotCompleted, r.ID, err)
	}

	if err := o.markDone(ctx, r); err != nil {
		if !live {
			return err
		}
		// Multica already has the completion, so a failing done mark must
		// never turn into a FailTask: the run stays finalizing and the
		// restart reconcile, whose CompleteTask is then refused, marks it done.
		o.logger.Warn("mark run done failed after completion", "run", r.ID, "error", err)
		return nil
	}
	if !live && k.ownsIssue {
		if err := o.postRunNotice(ctx, r, multicaclient.MessageText, restartIssueNotice, "restart-issue-notice"); err != nil {
			o.logger.Warn("post restart notice failed", "run", r.ID, "error", err)
		}
	}
	return nil
}
