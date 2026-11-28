// Package axtest provides an in-memory ax.Client test double. It lives in its
// own package so it never compiles into the shipped binary.
package axtest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type key struct{ atespace, name string }

// fakeTask is what the server's store keeps, plus the lifecycle state the fake
// synthesizes in place of the live actor overlay.
type fakeTask struct {
	meta  *v1alpha1.ObjectMeta
	spec  *v1alpha1.TaskSpec
	state v1alpha1.TaskState
	// failReason is the Ready reason of a FAILED task.
	failReason string
	// changed is the Ready condition's update time.
	changed time.Time
}

// FakeClient is an in-memory ax.Client mirroring the pinned ax-server's error
// semantics. It is safe for concurrent use. Construct it with New.
type FakeClient struct {
	mu             sync.Mutex
	tasks          map[key]*fakeTask
	gateways       map[key]*v1alpha1.Gateway
	calls          map[string]int
	suspendingNext int

	// Errors, when set for a method name (e.g. "ResumeTask"), is returned
	// verbatim from that method without changing state.
	Errors map[string]error

	// ResumeLatency delays ResumeTask; the mutex is released while waiting.
	ResumeLatency time.Duration
}

var _ ax.Client = (*FakeClient)(nil)

// New returns a FakeClient with no tasks or gateways.
func New() *FakeClient {
	return &FakeClient{
		tasks:    map[key]*fakeTask{},
		gateways: map[key]*v1alpha1.Gateway{},
		calls:    map[string]int{},
		Errors:   map[string]error{},
	}
}

// CallsOf reports how often the named method was invoked.
func (f *FakeClient) CallsOf(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[name]
}

// SetSuspendingNext makes the next n SuspendTask calls report the transient
// TASK_STATE_SUSPENDING instead of TASK_STATE_SUSPENDED.
func (f *FakeClient) SetSuspendingNext(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendingNext = n
}

// CrashTask marks the task FAILED with Ready reason SandboxCrashed, as the
// server reports a crashed actor. The task then refuses ResumeTask and
// SuspendTask.
func (f *FakeClient) CrashTask(_ context.Context, atespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["CrashTask"]++
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return notFound("task", atespace, name)
	}
	t.transition(v1alpha1.TaskState_TASK_STATE_FAILED, v1alpha1.ReasonSandboxCrashed)
	return nil
}

// SetTaskState forces the task into state, as the server would report it.
func (f *FakeClient) SetTaskState(_ context.Context, atespace, name string, state v1alpha1.TaskState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return notFound("task", atespace, name)
	}
	t.transition(state, t.failReason)
	return nil
}

// FailProvisioning marks the task FAILED without an outcome and with Ready
// reason ActorResumeFailed, as the server does when a resume finds no room;
// it stays resumable.
func (f *FakeClient) FailProvisioning(_ context.Context, atespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return notFound("task", atespace, name)
	}
	t.transition(v1alpha1.TaskState_TASK_STATE_FAILED, v1alpha1.ReasonActorResumeFailed)
	return nil
}

// record counts a call and returns its injected error, if any. f.mu must be
// held.
func (f *FakeClient) record(method string) error {
	f.calls[method]++
	return f.Errors[method]
}

// CreateTask stores the task and reports it TASK_STATE_SUSPENDED, as the
// server does once the actor is provisioned. A duplicate name fails with
// FailedPrecondition, as ax-server reports it.
func (f *FakeClient) CreateTask(_ context.Context, task *v1alpha1.Task) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("CreateTask"); err != nil {
		return nil, err
	}
	k, err := metaKey("task", task.GetMetadata())
	if err != nil {
		return nil, err
	}
	if _, ok := f.tasks[k]; ok {
		return nil, status.Errorf(codes.FailedPrecondition, "task %s/%s already exists and is immutable", k.atespace, k.name)
	}
	now := time.Now()
	stored := &fakeTask{
		meta:    proto.Clone(task.GetMetadata()).(*v1alpha1.ObjectMeta),
		spec:    proto.Clone(task.GetSpec()).(*v1alpha1.TaskSpec),
		state:   v1alpha1.TaskState_TASK_STATE_SUSPENDED,
		changed: now,
	}
	stored.meta.CreateTime = timestamppb.New(now)
	stored.meta.UpdateTime = timestamppb.New(now)
	f.tasks[k] = stored
	return stored.render(), nil
}

// GetTask returns a copy with a status synthesized from the task's state.
func (f *FakeClient) GetTask(_ context.Context, atespace, name string) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("GetTask"); err != nil {
		return nil, err
	}
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return nil, notFound("task", atespace, name)
	}
	return t.render(), nil
}

// ListTasks returns up to pageSize (default 50) tasks of the atespace in name
// order, continuing at the offset in pageToken, as the server pages.
func (f *FakeClient) ListTasks(_ context.Context, atespace string, pageSize int32, pageToken string) (*v1alpha1.ListTasksResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("ListTasks"); err != nil {
		return nil, err
	}
	offset := 0
	if pageToken != "" {
		n, err := strconv.Atoi(pageToken)
		if err != nil || n < 0 {
			return nil, status.Errorf(codes.InvalidArgument, "invalid page token %q", pageToken)
		}
		offset = n
	}
	limit := int(pageSize)
	if limit <= 0 {
		limit = 50
	}
	var names []string
	for k := range f.tasks {
		if k.atespace == atespace {
			names = append(names, k.name)
		}
	}
	slices.Sort(names)
	resp := &v1alpha1.ListTasksResponse{}
	for i := offset; i < len(names); i++ {
		if len(resp.Tasks) == limit {
			resp.NextPageToken = strconv.Itoa(i)
			break
		}
		resp.Tasks = append(resp.Tasks, f.tasks[key{atespace, names[i]}].render())
	}
	return resp, nil
}

// Backdate sets every timestamp of the task to at, as if AX last changed it
// then.
func (f *FakeClient) Backdate(atespace, name string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return notFound("task", atespace, name)
	}
	t.meta.CreateTime = timestamppb.New(at)
	t.meta.UpdateTime = timestamppb.New(at)
	t.changed = at
	return nil
}

// DeleteTask drops the task. Like the server, it is not idempotent.
func (f *FakeClient) DeleteTask(_ context.Context, atespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("DeleteTask"); err != nil {
		return err
	}
	k := key{atespace, name}
	if _, ok := f.tasks[k]; !ok {
		return notFound("task", atespace, name)
	}
	delete(f.tasks, k)
	return nil
}

// ResumeTask marks the task WORKING. Injections apply in order: Errors,
// missing task, terminal state.
func (f *FakeClient) ResumeTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	f.mu.Lock()
	t, latency, err := f.prepareResume(atespace, name)
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if latency > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(latency):
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	t.transition(v1alpha1.TaskState_TASK_STATE_WORKING, "")
	return t.render(), nil
}

func (f *FakeClient) prepareResume(atespace, name string) (*fakeTask, time.Duration, error) {
	if err := f.record("ResumeTask"); err != nil {
		return nil, 0, err
	}
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return nil, 0, notFound("task", atespace, name)
	}
	if t.executionTerminal() {
		return nil, 0, status.Errorf(codes.FailedPrecondition, "task %q is in terminal state %v", name, t.state)
	}
	return t, f.ResumeLatency, nil
}

// SuspendTask marks the task SUSPENDED, or SUSPENDING while the
// SetSuspendingNext budget lasts.
func (f *FakeClient) SuspendTask(_ context.Context, atespace, name string) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("SuspendTask"); err != nil {
		return nil, err
	}
	t, ok := f.tasks[key{atespace, name}]
	if !ok {
		return nil, notFound("task", atespace, name)
	}
	if t.executionTerminal() {
		return nil, status.Errorf(codes.FailedPrecondition, "task %q is in terminal state %v", name, t.state)
	}
	if f.suspendingNext > 0 {
		f.suspendingNext--
		t.transition(v1alpha1.TaskState_TASK_STATE_SUSPENDING, t.failReason)
		return t.render(), nil
	}
	t.transition(v1alpha1.TaskState_TASK_STATE_SUSPENDED, "")
	return t.render(), nil
}

// GetGateway returns a copy of the stored gateway.
func (f *FakeClient) GetGateway(_ context.Context, atespace, name string) (*v1alpha1.Gateway, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("GetGateway"); err != nil {
		return nil, err
	}
	gw, ok := f.gateways[key{atespace, name}]
	if !ok {
		return nil, notFound("gateway", atespace, name)
	}
	return proto.Clone(gw).(*v1alpha1.Gateway), nil
}

// CreateGateway stores the gateway; a duplicate fails with AlreadyExists.
func (f *FakeClient) CreateGateway(_ context.Context, gateway *v1alpha1.Gateway) (*v1alpha1.Gateway, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("CreateGateway"); err != nil {
		return nil, err
	}
	k, err := metaKey("gateway", gateway.GetMetadata())
	if err != nil {
		return nil, err
	}
	if _, ok := f.gateways[k]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "gateway %q already exists in atespace %q", k.name, k.atespace)
	}
	return f.putGateway(k, gateway), nil
}

// UpdateGateway replaces a stored gateway. Stored tasks keep the rules they
// snapshotted at creation.
func (f *FakeClient) UpdateGateway(_ context.Context, gateway *v1alpha1.Gateway) (*v1alpha1.Gateway, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("UpdateGateway"); err != nil {
		return nil, err
	}
	k, err := metaKey("gateway", gateway.GetMetadata())
	if err != nil {
		return nil, err
	}
	if _, ok := f.gateways[k]; !ok {
		return nil, notFound("gateway", k.atespace, k.name)
	}
	return f.putGateway(k, gateway), nil
}

func (f *FakeClient) putGateway(k key, gateway *v1alpha1.Gateway) *v1alpha1.Gateway {
	f.gateways[k] = proto.Clone(gateway).(*v1alpha1.Gateway)
	return proto.Clone(gateway).(*v1alpha1.Gateway)
}

// DeleteGateway removes a stored gateway. Like the server, it is not
// idempotent, and it never touches stored tasks.
func (f *FakeClient) DeleteGateway(_ context.Context, atespace, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("DeleteGateway"); err != nil {
		return err
	}
	k := key{atespace, name}
	if _, ok := f.gateways[k]; !ok {
		return notFound("gateway", atespace, name)
	}
	delete(f.gateways, k)
	return nil
}

func metaKey(kind string, meta *v1alpha1.ObjectMeta) (key, error) {
	if meta.GetName() == "" || meta.GetAtespace() == "" {
		return key{}, status.Errorf(codes.InvalidArgument, "%s with metadata.name and metadata.atespace required", kind)
	}
	return key{meta.GetAtespace(), meta.GetName()}, nil
}

func notFound(kind, atespace, name string) error {
	return fmt.Errorf("%s %q not found in atespace %q: %w", kind, name, atespace, ax.ErrNotFound)
}

// transition moves the task to state; like the server's Ready condition, its
// update time changes only when the state or reason does.
func (t *fakeTask) transition(state v1alpha1.TaskState, failReason string) {
	if t.state != state || t.failReason != failReason {
		t.changed = time.Now()
	}
	t.state, t.failReason = state, failReason
}

// render returns the task as the RPCs report it, with a synthesized status.
func (t *fakeTask) render() *v1alpha1.Task {
	condStatus, reason, message := "False", v1alpha1.ReasonSuspended, "Actor is suspended"
	switch t.state {
	case v1alpha1.TaskState_TASK_STATE_WORKING:
		condStatus, reason, message = "True", v1alpha1.ReasonTaskRunning, "Task is running and its workspace is ready"
	case v1alpha1.TaskState_TASK_STATE_SUSPENDING:
		reason, message = v1alpha1.ReasonSuspending, "Actor is suspending"
	case v1alpha1.TaskState_TASK_STATE_FAILED:
		reason, message = t.failReason, "Actor is failed"
	}
	return &v1alpha1.Task{
		Metadata: proto.Clone(t.meta).(*v1alpha1.ObjectMeta),
		Spec:     proto.Clone(t.spec).(*v1alpha1.TaskSpec),
		Status: &v1alpha1.TaskStatus{
			State:   t.state,
			Attempt: 1,
			Conditions: []*v1alpha1.Condition{{
				Type:       v1alpha1.ConditionReady,
				Status:     condStatus,
				Reason:     reason,
				Message:    message,
				UpdateTime: timestamppb.New(t.changed),
			}},
		},
	}
}

// executionTerminal mirrors which tasks ax-server and Substrate refuse to
// resume: a FAILED task is terminal unless provisioning or resuming it failed.
func (t *fakeTask) executionTerminal() bool {
	switch t.state {
	case v1alpha1.TaskState_TASK_STATE_COMPLETED, v1alpha1.TaskState_TASK_STATE_CANCELLED:
		return true
	case v1alpha1.TaskState_TASK_STATE_FAILED:
		return t.failReason != v1alpha1.ReasonActorResumeFailed
	default:
		return false
	}
}
