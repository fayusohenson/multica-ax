package orchestrator

import (
	"context"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
)

// Session is one live agent session inside a task: a resumable event stream
// and the few operations a run needs. Errors match the agentclient sentinels.
type Session interface {
	SessionID() string
	// Workdir is the session's working directory inside the task.
	Workdir() string
	// Opened is the session as read when the handle was opened.
	Opened() agentapi.Session
	SendPrompt(ctx context.Context, id, text string) error
	Events(ctx context.Context, sinceID string) (<-chan agentapi.Event, error)
	LatestEventID(ctx context.Context) (string, error)
	Info(ctx context.Context) (agentapi.Session, error)
	Abort(ctx context.Context) error
	FileContent(ctx context.Context, path string) ([]byte, error)
	WriteFile(ctx context.Context, path string, data []byte) error
	Configure(ctx context.Context, cfg agentapi.RunConfig) error
	// PrepareWorkspace starts cloning or fetching repos; the session is busy
	// until it ends, then Info holds the outcome.
	PrepareWorkspace(ctx context.Context, repos []agentapi.Repo) error
	ClearSkills(ctx context.Context) error
	WriteSkillFile(ctx context.Context, name, path string, data []byte) error
	Close(ctx context.Context) error
	// WaitIdle blocks until no execution is active. Recovery uses it to detect
	// a turn that ended unobserved; Info then holds its terminal event.
	WaitIdle(ctx context.Context) error
}

// Agent opens sessions on one task's agent server.
type Agent interface {
	Start(ctx context.Context, req agentapi.CreateSessionRequest) (Session, error)
	Attach(ctx context.Context, sessionID string) (Session, error)
}

// AgentClient adapts c to Agent.
func AgentClient(c *agentclient.Client) Agent { return clientAgent{c} }

type clientAgent struct{ c *agentclient.Client }

func (a clientAgent) Start(ctx context.Context, req agentapi.CreateSessionRequest) (Session, error) {
	s, err := a.c.Start(ctx, req)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (a clientAgent) Attach(ctx context.Context, sessionID string) (Session, error) {
	s, err := a.c.Attach(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return s, nil
}
