package axtest

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func newTask(name string) *v1alpha1.Task {
	cfg, err := structpb.NewStruct(map[string]any{"model": "opencode"})
	if err != nil {
		panic(err)
	}
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "ns"},
		Spec: &v1alpha1.TaskSpec{
			Commands: []string{"/usr/local/bin/ax-task-runner"},
			Config:   cfg,
		},
	}
}

func TestFakeTaskLifecycle(t *testing.T) {
	ctx := context.Background()
	f := New()

	created, err := f.CreateTask(ctx, newTask("t1"))
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_SUSPENDED, created.GetStatus().GetState())
	require.Equal(t, int32(1), created.GetStatus().GetAttempt())
	requireReady(t, created, "False", v1alpha1.ReasonSuspended)

	_, err = f.CreateTask(ctx, newTask("t1"))
	require.ErrorIs(t, err, ax.ErrAlreadyExists)

	got, err := f.GetTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, created.GetStatus().GetState(), got.GetStatus().GetState())
	require.Equal(t, "/usr/local/bin/ax-task-runner", got.GetSpec().GetCommands()[0])

	resumed, err := f.ResumeTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_WORKING, resumed.GetStatus().GetState())
	requireReady(t, resumed, "True", v1alpha1.ReasonTaskRunning)

	suspended, err := f.SuspendTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_SUSPENDED, suspended.GetStatus().GetState())
	requireReady(t, suspended, "False", v1alpha1.ReasonSuspended)

	got, err = f.GetTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_SUSPENDED, got.GetStatus().GetState())

	require.NoError(t, f.DeleteTask(ctx, "ns", "t1"))
	_, err = f.GetTask(ctx, "ns", "t1")
	require.ErrorIs(t, err, ax.ErrNotFound)
	require.ErrorIs(t, f.DeleteTask(ctx, "ns", "t1"), ax.ErrNotFound)
}

func requireReady(t *testing.T, task *v1alpha1.Task, wantStatus, wantReason string) {
	t.Helper()
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionReady {
			require.Equal(t, wantStatus, c.GetStatus())
			require.Equal(t, wantReason, c.GetReason())
			return
		}
	}
	t.Fatalf("task %s/%s has no Ready condition", task.GetMetadata().GetAtespace(), task.GetMetadata().GetName())
}

func TestFakeMissingTask(t *testing.T) {
	ctx := context.Background()
	f := New()
	for name, call := range map[string]func() error{
		"GetTask":       func() error { _, err := f.GetTask(ctx, "ns", "gone"); return err },
		"DeleteTask":    func() error { return f.DeleteTask(ctx, "ns", "gone") },
		"ResumeTask":    func() error { _, err := f.ResumeTask(ctx, "ns", "gone"); return err },
		"SuspendTask":   func() error { _, err := f.SuspendTask(ctx, "ns", "gone"); return err },
		"CrashTask":     func() error { return f.CrashTask(ctx, "ns", "gone") },
		"DeleteGateway": func() error { return f.DeleteGateway(ctx, "ns", "gone") },
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, call(), ax.ErrNotFound)
		})
	}
}

func TestFakeSuspendingSettle(t *testing.T) {
	ctx := context.Background()
	f := New()
	_, err := f.CreateTask(ctx, newTask("t1"))
	require.NoError(t, err)

	f.SetSuspendingNext(1)
	suspending, err := f.SuspendTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_SUSPENDING, suspending.GetStatus().GetState())
	requireReady(t, suspending, "False", v1alpha1.ReasonSuspending)

	suspended, err := f.SuspendTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_SUSPENDED, suspended.GetStatus().GetState())
}

func TestFakePoolExhausted(t *testing.T) {
	ctx := context.Background()
	f := New()
	_, err := f.CreateTask(ctx, newTask("t1"))
	require.NoError(t, err)

	f.SetPoolExhausted(2)
	for i := range 2 {
		_, err = f.ResumeTask(ctx, "ns", "t1")
		require.Error(t, err)
		require.True(t, ax.IsTransient(err), "resume %d should be pool-exhausted", i)
		require.False(t, errors.Is(err, ax.ErrNotFound))
	}

	resumed, err := f.ResumeTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_WORKING, resumed.GetStatus().GetState())
	require.Equal(t, 3, f.CallsOf("ResumeTask"))
}

func TestFakeCrashTask(t *testing.T) {
	ctx := context.Background()
	f := New()
	_, err := f.CreateTask(ctx, newTask("t1"))
	require.NoError(t, err)

	_, err = f.ResumeTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.NoError(t, f.CrashTask(ctx, "ns", "t1"))

	got, err := f.GetTask(ctx, "ns", "t1")
	require.NoError(t, err)
	require.Equal(t, v1alpha1.TaskState_TASK_STATE_FAILED, got.GetStatus().GetState())
	require.Equal(t, v1alpha1.TaskStatusReason_TASK_STATUS_REASON_SANDBOX_CRASHED, got.GetStatus().GetStatusDetail().GetReason())
	requireReady(t, got, "False", v1alpha1.ReasonFailed)

	_, err = f.ResumeTask(ctx, "ns", "t1")
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = f.SuspendTask(ctx, "ns", "t1")
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	require.NoError(t, f.DeleteTask(ctx, "ns", "t1"))
	_, err = f.CreateTask(ctx, newTask("t1"))
	require.NoError(t, err)
}

func TestFakeGateways(t *testing.T) {
	ctx := context.Background()
	f := New()

	gw := func(rules int) *v1alpha1.Gateway {
		egress := []*ateapipb.EgressRule{
			{Https: &ateapipb.HttpsRule{Hostnames: []string{"api.github.com"}}},
		}[:rules]
		return &v1alpha1.Gateway{
			Metadata: &v1alpha1.ObjectMeta{Name: "multica-default", Atespace: "ns"},
			Spec:     &v1alpha1.GatewaySpec{Egress: egress},
		}
	}

	created, err := f.CreateGateway(ctx, gw(1))
	require.NoError(t, err)
	require.Len(t, created.GetSpec().GetEgress(), 1)

	_, err = f.CreateGateway(ctx, gw(1))
	require.ErrorIs(t, err, ax.ErrAlreadyExists)

	got, err := f.GetGateway(ctx, "ns", "multica-default")
	require.NoError(t, err)
	require.Len(t, got.GetSpec().GetEgress(), 1)

	updated, err := f.UpdateGateway(ctx, gw(0))
	require.NoError(t, err)
	require.Empty(t, updated.GetSpec().GetEgress())
	got, err = f.GetGateway(ctx, "ns", "multica-default")
	require.NoError(t, err)
	require.Empty(t, got.GetSpec().GetEgress())

	_, err = f.UpdateGateway(ctx, &v1alpha1.Gateway{Metadata: &v1alpha1.ObjectMeta{Name: "gone", Atespace: "ns"}})
	require.ErrorIs(t, err, ax.ErrNotFound)
	_, err = f.GetGateway(ctx, "ns", "gone")
	require.ErrorIs(t, err, ax.ErrNotFound)

	require.NoError(t, f.DeleteGateway(ctx, "ns", "multica-default"))
	_, err = f.GetGateway(ctx, "ns", "multica-default")
	require.ErrorIs(t, err, ax.ErrNotFound)
	require.ErrorIs(t, f.DeleteGateway(ctx, "ns", "multica-default"), ax.ErrNotFound)
}

func TestFakeErrorsKnob(t *testing.T) {
	ctx := context.Background()
	f := New()
	f.Errors["ResumeTask"] = errors.New("boom")

	_, err := f.ResumeTask(ctx, "ns", "t1")
	require.EqualError(t, err, "boom")
	require.Equal(t, 1, f.CallsOf("ResumeTask"))
	require.Equal(t, 0, f.CallsOf("SuspendTask"))
}

func TestFakeInvalidInput(t *testing.T) {
	ctx := context.Background()
	f := New()
	_, err := f.CreateTask(ctx, nil)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = f.CreateTask(ctx, &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "t1"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = f.CreateGateway(ctx, &v1alpha1.Gateway{Metadata: &v1alpha1.ObjectMeta{Atespace: "ns"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestFakeConcurrentUse(t *testing.T) {
	ctx := context.Background()
	f := New()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			name := "t" + string(rune('a'+i))
			if _, err := f.CreateTask(ctx, newTask(name)); err != nil {
				t.Errorf("create: %v", err)
				return
			}
			for range 5 {
				if _, err := f.ResumeTask(ctx, "ns", name); err != nil {
					t.Errorf("resume: %v", err)
				}
				if _, err := f.SuspendTask(ctx, "ns", name); err != nil {
					t.Errorf("suspend: %v", err)
				}
				if _, err := f.GetTask(ctx, "ns", name); err != nil {
					t.Errorf("get: %v", err)
				}
			}
		})
	}
	wg.Wait()
	require.Len(t, f.tasks, 8)
}
