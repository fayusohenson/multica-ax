// Package ax is the bridge's client for Google AX's ax.v1alpha1 control plane:
// the Task/Gateway gRPC client, the CONNECT-tunnel transport to an actor's
// agent server, egress rule derivation, entity naming, and load-time
// validation of AX's documented gateway and task rules.
//
// It uses the generated github.com/google/ax/pkg/apis/v1alpha1 types directly
// and never imports AX or Substrate internal packages.
package ax

import (
	"context"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

// Client is the subset of the ax.v1alpha1 AX service the bridge uses. Missing
// resources wrap ErrNotFound, duplicate creates wrap ErrAlreadyExists, and pool
// exhaustion satisfies IsTransient.
type Client interface {
	// CreateTask creates a Task. Tasks are immutable, so a changed spec means
	// DeleteTask + CreateTask. A new task starts TASK_STATE_SUSPENDED and runs
	// only once resumed. The bound Gateway's rules are copied onto the task at
	// creation; later Gateway edits never reach it.
	CreateTask(ctx context.Context, task *v1alpha1.Task) (*v1alpha1.Task, error)

	// GetTask returns the named Task with its current status.
	GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error)

	// ListTasks returns one page of the atespace's tasks. An empty
	// NextPageToken marks the last page.
	ListTasks(ctx context.Context, atespace string, pageSize int32, pageToken string) (*v1alpha1.ListTasksResponse, error)

	// DeleteTask deletes the Task and its actor. It is not idempotent: a
	// missing task reports ErrNotFound.
	DeleteTask(ctx context.Context, atespace, name string) error

	// ResumeTask resumes a suspended task. Resuming a crashed task does not
	// restart its command, so crash recovery must delete and recreate.
	ResumeTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error)

	// SuspendTask suspends a task, snapshotting its actor. The result may
	// report the transient TASK_STATE_SUSPENDING.
	SuspendTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error)

	// GetGateway returns the named Gateway.
	GetGateway(ctx context.Context, atespace, name string) (*v1alpha1.Gateway, error)

	// CreateGateway creates a Gateway.
	CreateGateway(ctx context.Context, gateway *v1alpha1.Gateway) (*v1alpha1.Gateway, error)

	// UpdateGateway replaces an existing Gateway's spec. There is no upsert
	// and no version precondition, so each gateway needs a single writer.
	UpdateGateway(ctx context.Context, gateway *v1alpha1.Gateway) (*v1alpha1.Gateway, error)

	// DeleteGateway deletes the named Gateway. It is not idempotent.
	DeleteGateway(ctx context.Context, atespace, name string) error
}
