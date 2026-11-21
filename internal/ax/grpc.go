package ax

import (
	"context"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

// gRPCClient implements Client over the generated AX gRPC stubs.
type gRPCClient struct {
	c v1alpha1.AXClient
}

// CreateTask implements Client.
func (g *gRPCClient) CreateTask(ctx context.Context, task *v1alpha1.Task) (*v1alpha1.Task, error) {
	out, err := g.c.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task})
	return out, classify(err)
}

// GetTask implements Client.
func (g *gRPCClient) GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	out, err := g.c.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: atespace, Name: name})
	return out, classify(err)
}

// ListTasks implements Client.
func (g *gRPCClient) ListTasks(ctx context.Context, atespace string, pageSize int32, pageToken string) (*v1alpha1.ListTasksResponse, error) {
	out, err := g.c.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: atespace, PageSize: pageSize, PageToken: pageToken})
	return out, classify(err)
}

// DeleteTask implements Client.
func (g *gRPCClient) DeleteTask(ctx context.Context, atespace, name string) error {
	_, err := g.c.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: atespace, Name: name})
	return classify(err)
}

// ResumeTask implements Client.
func (g *gRPCClient) ResumeTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	out, err := g.c.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: name})
	return out, classify(err)
}

// SuspendTask implements Client.
func (g *gRPCClient) SuspendTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	out, err := g.c.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: atespace, Name: name})
	return out, classify(err)
}

// GetGateway implements Client.
func (g *gRPCClient) GetGateway(ctx context.Context, atespace, name string) (*v1alpha1.Gateway, error) {
	out, err := g.c.GetGateway(ctx, &v1alpha1.GetGatewayRequest{Atespace: atespace, Name: name})
	return out, classify(err)
}

// CreateGateway implements Client.
func (g *gRPCClient) CreateGateway(ctx context.Context, gateway *v1alpha1.Gateway) (*v1alpha1.Gateway, error) {
	out, err := g.c.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{Gateway: gateway})
	return out, classify(err)
}

// UpdateGateway implements Client.
func (g *gRPCClient) UpdateGateway(ctx context.Context, gateway *v1alpha1.Gateway) (*v1alpha1.Gateway, error) {
	out, err := g.c.UpdateGateway(ctx, &v1alpha1.UpdateGatewayRequest{Gateway: gateway})
	return out, classify(err)
}

// DeleteGateway implements Client.
func (g *gRPCClient) DeleteGateway(ctx context.Context, atespace, name string) error {
	_, err := g.c.DeleteGateway(ctx, &v1alpha1.DeleteGatewayRequest{Atespace: atespace, Name: name})
	return classify(err)
}
