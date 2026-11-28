//go:build integration

package integration

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
)

// startMockModelRun runs the production OpenCode binary, behind the agent
// server's OpenCode harness, against a mock model inside the task.
func startMockModelRun(t *testing.T, dead bool, suffix string) *runFixture {
	t.Helper()
	profile := config.Profile{ModelEndpoints: []string{"fixture"}, Harnesses: []string{agentapi.HarnessOpenCode}, Agents: []string{"build"}}
	rf := startRun(t, mockModelTaskImage, "mock", profile, suffix)
	endpoint := agentapi.Endpoint{Name: "mock", Type: agentapi.EndpointOpenAIChat, BaseURL: "https://127.0.0.1:8443/v1", AuthHeader: "Authorization", Model: "mock-model"}
	if dead {
		// A refused port fails the turn promptly and deterministically.
		endpoint.BaseURL = "https://127.0.0.1:1/v1"
	}
	inner := rf.agentFor
	rf.agentFor = func(taskName string) (orchestrator.Agent, error) {
		p, err := inner(taskName)
		if err != nil {
			return nil, err
		}
		return mockRouted{p, endpoint}, nil
	}
	rf.orch = orchestrator.New(orchestrator.Deps{
		Store:       rf.store,
		Multica:     rf.multica,
		AX:          rf.ax,
		Credentials: kube.NewK8sCredentials(rf.cluster.client),
		AgentFor:    rf.agentFor,
		Cfg:         rf.cfg,
	})
	return rf
}

// mockRouted replaces the run's endpoint with the image's localhost mock model.
type mockRouted struct {
	orchestrator.Agent
	endpoint agentapi.Endpoint
}

func (p mockRouted) Start(ctx context.Context, opts agentapi.CreateSessionRequest) (orchestrator.Session, error) {
	sess, err := p.Agent.Start(ctx, opts)
	if err != nil {
		return nil, err
	}
	return mockSession{sess, p.endpoint}, nil
}

func (p mockRouted) Attach(ctx context.Context, id string) (orchestrator.Session, error) {
	sess, err := p.Agent.Attach(ctx, id)
	if err != nil {
		return nil, err
	}
	return mockSession{sess, p.endpoint}, nil
}

type mockSession struct {
	orchestrator.Session
	endpoint agentapi.Endpoint
}

func (s mockSession) Configure(ctx context.Context, cfg agentapi.RunConfig) error {
	cfg.Endpoint = &s.endpoint
	return s.Session.Configure(ctx, cfg)
}

// TestOpenCodeMockModelProviderError checks that a provider error surfaces as an
// error transcript. HandleTask does not call /fail; ClaimLoop does.
func TestOpenCodeMockModelProviderError(t *testing.T) {
	rf := startMockModelRun(t, true, "mock-error")
	m := rf.multicaServer

	err := rf.handle(t)
	if err == nil {
		t.Fatalf("HandleTask succeeded; want a provider error (multica calls: %s)", m.summary())
	}
	t.Logf("provider error surfaced as: %v", err)
	if strings.Contains(err.Error(), "context deadline exceeded") {
		t.Fatalf("the provider error must surface promptly, not via the run deadline: %v", err)
	}
	if run := rf.run(t); run.Status != "failed" {
		t.Fatalf("run status = %q, want failed (err: %v; multica calls: %s)", run.Status, err, m.summary())
	}
	if !m.transcriptHasType("error") {
		t.Fatalf("transcripts = %v, want an error transcript (err: %v; multica calls: %s)", m.transcripts(), err, m.summary())
	}
	if got := m.callsFor("fail"); got != 0 {
		t.Fatalf("/fail calls = %d, want 0 (the claim loop reports failures, not HandleTask)", got)
	}
	if got := m.callsFor("complete"); got != 0 {
		t.Fatalf("/complete calls = %d, want 0 (multica calls: %s)", got, m.summary())
	}
	seq := m.statusSequence()
	if len(seq) > 0 && seq[0] != "in_progress" {
		t.Fatalf("issue statuses = %v, want in_progress first", seq)
	}
	if strings.Join(seq, ",") == "in_progress,in_review" {
		t.Fatalf("issue statuses = %v, a failed run must not move the issue to in_review", seq)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)
}

// TestOpenCodeMockModelHappyPath runs one real OpenCode turn end to end, then
// checks that the session survives a suspend and cold resume.
func TestOpenCodeMockModelHappyPath(t *testing.T) {
	rf := startMockModelRun(t, false, "mock-ok")
	m := rf.multicaServer

	if err := rf.handle(t); err != nil {
		t.Fatalf("HandleTask: %v (multica calls: %s)", err, m.summary())
	}
	run := rf.run(t)
	if run.Status != "done" {
		t.Fatalf("run status = %q, want done (multica calls: %s)", run.Status, m.summary())
	}
	if !strings.Contains(m.completeOutput(), "real OpenCode completed the turn") {
		t.Fatalf("completion output = %q, want the mock model's reply", m.completeOutput())
	}
	if m.transcriptCount("real OpenCode completed the turn") == 0 {
		t.Fatalf("transcripts = %v, want the mock model's reply", m.transcripts())
	}
	if seq := m.statusSequence(); strings.Join(seq, ",") != "in_progress,in_review" {
		t.Fatalf("issue statuses = %v, want [in_progress in_review]", seq)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "SUSPENDED", 60*time.Second)

	verifyColdResumeSessionAttach(t, rf, run.ProviderSessionID, run.EventCursor)
}

// verifyColdResumeSessionAttach resumes the suspended task, which boots a fresh
// process tree over the preserved disk, and attaches to the journaled agent
// server session. The expected outcome is that the same session attaches and
// its event log continues past the pre-suspend cursor. ErrSessionGone is
// accepted and logged, because the bridge then falls back to a fresh session.
// Any other outcome fails.
func verifyColdResumeSessionAttach(t *testing.T, rf *runFixture, sessionID, preCursor string) {
	t.Helper()
	if sessionID == "" {
		t.Fatal("no provider session ID journaled")
	}
	preSeq, err := strconv.ParseInt(preCursor, 10, 64)
	if err != nil || preSeq <= 0 {
		t.Fatalf("pre-suspend cursor %q is not a positive decimal", preCursor)
	}

	if _, err := rf.ax.ResumeTask(rf.ctx, rf.cfg.AX.Atespace, rf.taskName); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	waitForState(rf.ctx, t, rf.ax, rf.cfg.AX.Atespace, rf.taskName, "WORKING", 60*time.Second)

	prov, err := rf.agentFor(rf.taskName)
	if err != nil {
		t.Fatalf("reach the agent server: %v", err)
	}
	// The agent server takes seconds to bind after a cold resume; retry
	// transient errors until a definitive answer.
	var sess orchestrator.Session
	var attachErr error
	for attachDeadline := time.Now().Add(60 * time.Second); ; time.Sleep(2 * time.Second) {
		sess, attachErr = prov.Attach(rf.ctx, sessionID)
		if attachErr == nil || errors.Is(attachErr, agentclient.ErrSessionGone) || time.Now().After(attachDeadline) {
			break
		}
	}
	switch {
	case errors.Is(attachErr, agentclient.ErrSessionGone):
		t.Run("attach falls back to a fresh session", func(t *testing.T) {
			t.Logf("Attach(%q) = ErrSessionGone; the bridge's fresh-session path applies", sessionID)
		})
		return
	case attachErr != nil:
		t.Fatalf("attach after cold resume: %v", attachErr)
	}
	defer func() { _ = sess.Close(rf.ctx) }()

	t.Run("attach-by-session-id survives the cold resume", func(t *testing.T) {
		if got := sess.SessionID(); got != sessionID {
			t.Fatalf("attached session ID = %q, want the journaled %q", got, sessionID)
		}
	})

	end, err := sess.LatestEventID(rf.ctx)
	if err != nil {
		t.Fatalf("LatestEventID after the cold resume: %v", err)
	}
	if endSeq, err := strconv.ParseInt(end, 10, 64); err != nil || endSeq < preSeq {
		t.Fatalf("durable event end after the cold resume = %q, want >= the pre-suspend cursor %q", end, preCursor)
	}

	// A follow-up turn must append past the pre-suspend cursor.
	if err := sess.SendPrompt(rf.ctx, "follow-up-after-resume", "Reply with the single word: resumed"); err != nil {
		t.Fatalf("follow-up prompt after the cold resume: %v", err)
	}
	for contDeadline := time.Now().Add(90 * time.Second); ; time.Sleep(time.Second) {
		end, err := sess.LatestEventID(rf.ctx)
		if err != nil {
			t.Fatalf("LatestEventID after the follow-up turn: %v", err)
		}
		if seq, err := strconv.ParseInt(end, 10, 64); err == nil && seq > preSeq {
			t.Run("events continue from the pre-suspend cursor", func(t *testing.T) {
				t.Logf("the cold-resumed session's durable log continued from %q to %q", preCursor, end)
			})
			return
		}
		if time.Now().After(contDeadline) {
			t.Fatalf("the follow-up turn produced no events past the pre-suspend cursor %q (durable end %q)", preCursor, end)
		}
	}
}
