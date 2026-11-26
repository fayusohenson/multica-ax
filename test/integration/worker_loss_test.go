//go:build integration

package integration

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/fayusohenson/multica-ax/internal/agentserver/fixture"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/orchestrator"
	"github.com/fayusohenson/multica-ax/internal/provider"
	"github.com/fayusohenson/multica-ax/internal/provider/agentclient"
)

// tokenAtEnd records the task token Secret when the run completes.
type tokenAtEnd struct {
	multicaclient.Client
	creds kube.Credentials
	ref   kube.CredentialRef

	mu    sync.Mutex
	token string
	read  bool
}

func (c *tokenAtEnd) CompleteTask(ctx context.Context, task multicaclient.Task, output string) error {
	token, _ := c.creds.GetSecret(ctx, c.ref.Namespace, c.ref.Secret, c.ref.Key)
	c.mu.Lock()
	c.token, c.read = token, true
	c.mu.Unlock()
	return c.Client.CompleteTask(ctx, task, output)
}

// partition is a TCP proxy to the router that can drop every connection and
// refuse new ones for a while, like a bridge-router partition.
type partition struct {
	ln       net.Listener
	upstream string

	mu      sync.Mutex
	conns   []net.Conn
	until   time.Time
	dropped int
	after   int
}

func newPartition(t *testing.T, upstream string) *partition {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &partition{ln: ln, upstream: upstream}
	t.Cleanup(func() { _ = ln.Close() })
	go p.serve()
	return p
}

func (p *partition) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		refused := time.Now().Before(p.until)
		if !refused {
			p.conns = append(p.conns, c)
			if !p.until.IsZero() {
				p.after++
			}
		}
		p.mu.Unlock()
		if refused {
			_ = c.Close()
			continue
		}
		go func() {
			up, err := net.Dial("tcp", p.upstream)
			if err != nil {
				_ = c.Close()
				return
			}
			go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
			_, _ = io.Copy(c, up)
			_ = c.Close()
		}()
	}
}

// cut drops every open connection and refuses new ones for d.
func (p *partition) cut(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.until = time.Now().Add(d)
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.dropped += len(p.conns)
	p.conns = nil
}

func (p *partition) counts() (dropped, after int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dropped, p.after
}

func waitForTranscript(t *testing.T, m *multicaFixture, text string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for m.transcriptCount(text) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no %q transcript after %s (multica calls: %s)", text, timeout, m.summary())
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestRouterPartitionMidRunCompletes cuts the bridge off from the router for
// 20s mid-turn while the actor keeps running: the run must re-open its stream
// from the cursor and complete, with every transcript posted once and the task
// token still set at completion.
func TestRouterPartitionMidRunCompletes(t *testing.T) {
	rf := startRun(t, fixtureTaskImage, "fixture", fixtureProfile(), "partition")
	m := rf.multicaServer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	endpoint, err := connectEndpoint(rf.cluster.routerEndpoint)
	if err != nil {
		t.Fatalf("router CONNECT endpoint: %v", err)
	}
	p := newPartition(t, endpoint)
	providerFor := func(profile, taskName string) (provider.Provider, error) {
		hc, err := ax.NewActorHTTPClient(ax.RouterConfig{
			ConnectEndpoint: p.ln.Addr().String(),
			Atespace:        rf.cluster.atespace,
			Actor:           taskName,
			Password:        fixturePassword,
		})
		if err != nil {
			return nil, err
		}
		return agentclient.New(profile, hc), nil
	}
	creds := kube.NewK8sCredentials(rf.cluster.client)
	mc := &tokenAtEnd{Client: rf.multica, creds: creds, ref: kube.TaskTokenCredentialRef(rf.cfg.Credentials.Namespace, rf.taskName)}
	orch := orchestrator.New(orchestrator.Deps{
		Store:       rf.store,
		Multica:     mc,
		AX:          rf.ax,
		Credentials: creds,
		ProviderFor: providerFor,
		Cfg:         rf.cfg,
	})
	task := rf.task
	task.TriggerCommentContent = fixture.SlowMarker
	if err := rf.multica.StartTask(ctx, &task); err != nil {
		t.Fatalf("StartTask: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- orch.HandleTask(ctx, task) }()

	waitForTranscript(t, m, "fixture progress 1", 3*time.Minute)
	p.cut(20 * time.Second)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("HandleTask: %v (multica calls: %s)", err, m.summary())
		}
	case <-ctx.Done():
		t.Fatalf("HandleTask did not return: %v", ctx.Err())
	}
	if dropped, after := p.counts(); dropped == 0 || after == 0 {
		t.Fatalf("partition dropped %d connections and saw %d after it; the stream was not lost and re-opened", dropped, after)
	}
	if run := rf.run(t); run.Status != "done" {
		t.Fatalf("run status = %q, want done (multica calls: %s)", run.Status, m.summary())
	}
	if got := m.transcriptCount(fixture.Reply); got != 1 {
		t.Fatalf("reply transcripts = %d, want 1", got)
	}
	seen := map[string]int{}
	for _, msg := range m.transcripts() {
		if msg.Type == "error" {
			t.Fatalf("unexpected error transcript %q", msg.Content)
		}
		seen[msg.Content]++
	}
	for content, n := range seen {
		if n > 1 {
			t.Fatalf("transcript %q posted %d times", content, n)
		}
	}
	if !strings.Contains(m.completeOutput(), fixture.Reply) {
		t.Fatalf("completion output = %q, want the fixture reply", m.completeOutput())
	}
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if !mc.read || mc.token != m.taskToken {
		t.Fatalf("task token at completion = %q (read %v), want it still set", mc.token, mc.read)
	}
}

// TestWorkerLossMidRunReportedOnce deletes the worker pods mid-turn. Substrate
// v1.0.0 does not move a running actor: the worker SIGTERMs it, the agent
// server ends the turn with an error and the actor crashes. The run must fail
// with exactly one error transcript; on a Substrate that moves the actor it
// may instead complete with its reply posted once.
func TestWorkerLossMidRunReportedOnce(t *testing.T) {
	rf := startRun(t, fixtureTaskImage, "fixture", fixtureProfile(), "worker-loss")
	m := rf.multicaServer
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)

	task := rf.task
	task.TriggerCommentContent = fixture.SlowMarker
	if err := rf.multica.StartTask(ctx, &task); err != nil {
		t.Fatalf("StartTask: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- rf.orch.HandleTask(ctx, task) }()

	waitForTranscript(t, m, "fixture progress 1", 3*time.Minute)
	deleteWorkerPods(ctx, t, rf.cluster)

	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatalf("HandleTask did not return: %v (multica calls: %s)", ctx.Err(), m.summary())
	}
	errorPosts := 0
	for _, msg := range m.transcripts() {
		if msg.Type == "error" {
			errorPosts++
		}
	}
	if err == nil {
		if errorPosts != 0 || m.transcriptCount(fixture.Reply) != 1 {
			t.Fatalf("recovered run: error transcripts = %d, reply transcripts = %d; want 0 and 1", errorPosts, m.transcriptCount(fixture.Reply))
		}
		return
	}
	t.Logf("run failed after the worker loss: %v", err)
	if run := rf.run(t); run.Status != "failed" {
		t.Fatalf("run status = %q, want failed", run.Status)
	}
	if errorPosts != 1 {
		t.Fatalf("error transcripts = %d, want the loss reported once: %+v", errorPosts, m.transcripts())
	}
}

// deleteWorkerPods deletes every worker pod, which includes the one hosting the
// run's actor, and waits at cleanup for the pool to be ready again so later
// tests have workers.
func deleteWorkerPods(ctx context.Context, t *testing.T, c *cluster) {
	t.Helper()
	ns := envOr("INTEGRATION_WORKER_NAMESPACE", "multica-it-workers")
	pool := envOr("INTEGRATION_WORKER_POOL", "multica-it")
	pods, err := c.client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil || len(pods.Items) == 0 {
		t.Fatalf("list worker pods in %s: %v (found %d)", ns, err, len(pods.Items))
	}
	for _, pod := range pods.Items {
		if err := c.client.CoreV1().Pods(ns).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete worker pod %s: %v", pod.Name, err)
		}
		t.Logf("deleted worker pod %s (%s)", pod.Name, pod.Status.PodIP)
	}
	t.Cleanup(func() {
		wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer wcancel()
		for wctx.Err() == nil {
			dep, err := c.client.AppsV1().Deployments(ns).Get(wctx, pool, metav1.GetOptions{})
			if err == nil && dep.Spec.Replicas != nil && dep.Status.ReadyReplicas >= *dep.Spec.Replicas &&
				dep.Status.UpdatedReplicas >= *dep.Spec.Replicas && dep.Status.Replicas == *dep.Spec.Replicas {
				return
			}
			time.Sleep(time.Second)
		}
		t.Errorf("worker pool %s/%s did not become ready again", ns, pool)
	})
}
