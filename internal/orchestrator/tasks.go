package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

const taskTokenClearTimeout = 5 * time.Second

// rotateTaskToken writes the run's task credential into the per-task Secret
// the egress gateway injects, before the actor can fetch anything; the actor
// never sees the token. Errors never include the token.
func (o *Orchestrator) rotateTaskToken(ctx context.Context, actorName string, task multicaclient.Task) error {
	if strings.TrimSpace(actorName) == "" {
		return errors.New("orchestrator: rotate task token: actor name is empty")
	}
	if strings.TrimSpace(task.AuthToken) == "" {
		return fmt.Errorf("orchestrator: rotate task token for actor %q: task credential is empty", actorName)
	}
	ref := config.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, actorName)
	if err := o.credentials.EnsureSecret(ctx, ref.Namespace, ref.Secret, ref.Key, task.AuthToken); err != nil {
		return fmt.Errorf("orchestrator: rotate task token for actor %q: %w", actorName, err)
	}
	return nil
}

// clearTaskToken blanks the per-task Secret at run end so the credential
// expires with the run, on a detached context. A Secret deleted with its task
// is not recreated.
func (o *Orchestrator) clearTaskToken(ctx context.Context, actorName string) error {
	if strings.TrimSpace(actorName) == "" {
		return errors.New("orchestrator: clear task token: actor name is empty")
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
	defer cancel()
	ref := config.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, actorName)
	if _, err := o.credentials.GetSecret(ctx, ref.Namespace, ref.Secret, ref.Key); errors.Is(err, kube.ErrNotFound) {
		return nil
	}
	if err := o.credentials.EnsureSecret(ctx, ref.Namespace, ref.Secret, ref.Key, ""); err != nil {
		return fmt.Errorf("orchestrator: clear task token for actor %q: %w", actorName, err)
	}
	return nil
}

// suspendAndTouch best-effort suspends the run's task and refreshes its
// activity row, or drops the row when the task does not exist.
func (o *Orchestrator) suspendAndTouch(ctx context.Context, r *journal.Run) {
	if o.suspend(ctx, r) {
		if err := o.store.DeleteActorActivity(ctx, r.ActorName); err != nil {
			o.logger.Warn("forget vanished task failed", "run", r.ID, "task", r.ActorName, "error", err)
		}
		return
	}
	o.touch(ctx, r)
}

// suspendFailedRun best-effort suspends a failed live run's task and
// refreshes its activity row. A vanished task's row is kept: the TTL sweep's
// removal also deletes a gateway the failed ensure may have left behind.
func (o *Orchestrator) suspendFailedRun(ctx context.Context, r *journal.Run) {
	if !o.suspend(ctx, r) {
		o.touch(ctx, r)
	}
}

// suspend best-effort suspends the run's task and reports whether the task
// does not exist.
func (o *Orchestrator) suspend(ctx context.Context, r *journal.Run) (gone bool) {
	if r.ActorName == "" {
		return false
	}
	_, err := o.ax.SuspendTask(ctx, o.axAtespace(), r.ActorName)
	if errors.Is(err, ax.ErrNotFound) {
		return true
	}
	if err != nil {
		o.logger.Warn("suspend task failed", "run", r.ID, "task", r.ActorName, "error", err)
	}
	return false
}

func (o *Orchestrator) touch(ctx context.Context, r *journal.Run) {
	if r.ActorName == "" {
		return
	}
	if err := o.store.TouchActor(ctx, r.ActorName, time.Now().UTC()); err != nil {
		o.logger.Warn("touch task activity failed", "run", r.ID, "task", r.ActorName, "error", err)
	}
}

// deleteTaskAndGateway deletes a task and its per-task gateway and forgets the
// gateway memo entry. Neither AX delete is idempotent, so NotFound is success.
// The task goes first so an interrupted teardown leaves at worst an orphaned
// gateway, never a task bound to a missing one.
func (o *Orchestrator) deleteTaskAndGateway(ctx context.Context, taskName string) error {
	if err := o.ax.DeleteTask(ctx, o.axAtespace(), taskName); err != nil && !errors.Is(err, ax.ErrNotFound) {
		return fmt.Errorf("orchestrator: delete task %q: %w", taskName, err)
	}
	if err := o.ax.DeleteGateway(ctx, o.axAtespace(), taskName); err != nil && !errors.Is(err, ax.ErrNotFound) {
		return fmt.Errorf("orchestrator: delete task %q gateway: %w", taskName, err)
	}
	o.gatewaysMu.Lock()
	delete(o.gatewaysEnsured, taskName)
	o.gatewaysMu.Unlock()
	return nil
}

// removeTask deletes a task for good: the task, its gateway, its token Secret
// and, last, its activity row, so the TTL sweep retries a failed removal.
func (o *Orchestrator) removeTask(ctx context.Context, taskName string) error {
	if err := o.deleteTaskAndGateway(ctx, taskName); err != nil {
		return err
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), taskTokenClearTimeout)
	defer cancel()
	ref := config.TaskTokenCredentialRef(o.cfg.Credentials.Namespace, taskName)
	if err := o.credentials.DeleteSecret(dctx, ref.Namespace, ref.Secret); err != nil && !errors.Is(err, kube.ErrNotFound) {
		o.logger.Warn("delete task token secret failed", "task", taskName, "error", err)
	}
	if err := o.store.DeleteActorActivity(ctx, taskName); err != nil {
		return fmt.Errorf("orchestrator: forget task %q: %w", taskName, err)
	}
	return nil
}
