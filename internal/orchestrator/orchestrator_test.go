package orchestrator

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/ax/axtest"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
	v1 "github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// recAX records ax.Client calls in order and injects per-method failures via
// failOn.
type recAX struct {
	ax.Client
	mu       sync.Mutex
	calls    []string
	failOn   map[string]error
	created  []createdTask
	gateways []gatewayWrite
	// suspendCtxErrs records ctx.Err() at each SuspendTask call.
	suspendCtxErrs []error
}

type createdTask struct {
	name string
	spec *v1.TaskSpec
}

type gatewayWrite struct {
	action string // "create" or "update"
	name   string
	rules  []*ateapipb.EgressRule
}

func (r *recAX) record(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, name)
	if err, ok := r.failOn[name]; ok {
		return err
	}
	return nil
}

func (r *recAX) callSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

func (r *recAX) resetCalls() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = nil
}

func (r *recAX) GetTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	if err := r.record("GetTask"); err != nil {
		return nil, err
	}
	return r.Client.GetTask(ctx, atespace, name)
}

func (r *recAX) CreateTask(ctx context.Context, task *v1.Task) (*v1.Task, error) {
	if err := r.record("CreateTask"); err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.created = append(r.created, createdTask{name: task.GetMetadata().GetName(), spec: task.GetSpec()})
	r.mu.Unlock()
	return r.Client.CreateTask(ctx, task)
}

func (r *recAX) ResumeTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	if err := r.record("ResumeTask"); err != nil {
		return nil, err
	}
	return r.Client.ResumeTask(ctx, atespace, name)
}

func (r *recAX) SuspendTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	if err := r.record("SuspendTask"); err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.suspendCtxErrs = append(r.suspendCtxErrs, ctx.Err())
	r.mu.Unlock()
	return r.Client.SuspendTask(ctx, atespace, name)
}

func (r *recAX) suspendCtxErr(n int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n >= len(r.suspendCtxErrs) {
		return fmt.Errorf("no SuspendTask call #%d recorded", n+1)
	}
	return r.suspendCtxErrs[n]
}

func (r *recAX) DeleteTask(ctx context.Context, atespace, name string) error {
	if err := r.record("DeleteTask"); err != nil {
		return err
	}
	return r.Client.DeleteTask(ctx, atespace, name)
}

func (r *recAX) DeleteGateway(ctx context.Context, atespace, name string) error {
	if err := r.record("DeleteGateway"); err != nil {
		return err
	}
	return r.Client.DeleteGateway(ctx, atespace, name)
}

func (r *recAX) GetGateway(ctx context.Context, atespace, name string) (*v1.Gateway, error) {
	if err := r.record("GetGateway"); err != nil {
		return nil, err
	}
	return r.Client.GetGateway(ctx, atespace, name)
}

func (r *recAX) CreateGateway(ctx context.Context, gateway *v1.Gateway) (*v1.Gateway, error) {
	if err := r.record("CreateGateway"); err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.gateways = append(r.gateways, gatewayWrite{action: "create", name: gateway.GetMetadata().GetName(), rules: gateway.GetSpec().GetEgress()})
	r.mu.Unlock()
	return r.Client.CreateGateway(ctx, gateway)
}

func (r *recAX) UpdateGateway(ctx context.Context, gateway *v1.Gateway) (*v1.Gateway, error) {
	if err := r.record("UpdateGateway"); err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.gateways = append(r.gateways, gatewayWrite{action: "update", name: gateway.GetMetadata().GetName(), rules: gateway.GetSpec().GetEgress()})
	r.mu.Unlock()
	return r.Client.UpdateGateway(ctx, gateway)
}

func (r *recAX) createdSnapshot() []createdTask {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]createdTask(nil), r.created...)
}

func (r *recAX) gatewaySnapshot() []gatewayWrite {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]gatewayWrite(nil), r.gateways...)
}

type traceLog struct {
	mu     sync.Mutex
	events []string
}

func newTraceLog() *traceLog { return &traceLog{} }

func (t *traceLog) add(s string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, s)
}

func (t *traceLog) snapshot() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.events...)
}

type fakeSession struct {
	mu         sync.Mutex
	id         string
	prompts    []string
	sendErrs   []error // indexed by call; beyond the slice, sends succeed
	history    []provider.Message
	historyErr error
	closed     bool
	aborts     int
	abortErr   error
	onSend     func(text string)

	// events is served by Events when no per-call script applies. With no
	// script at all, Events delivers one turn_end so runs reach finalization.
	events []provider.Event
	// eventScripts[n] scripts the (n+1)th Events call.
	eventScripts [][]provider.Event
	eventCalls   int
	// sinceIDs records the cursor each Events call resumed from.
	sinceIDs []string
	// eventsErrs is indexed by Events call; beyond the slice, calls succeed.
	eventsErrs []error
	// defaultSeq seeds the synthetic turn_end IDs from wall-clock nanoseconds,
	// so a recreated session still yields IDs above an earlier one's.
	defaultSeq  int64
	latestID    string
	latestErr   error
	latestCalls int
	// eventsCh is returned verbatim by the first unscripted Events call; later
	// calls get the next extraCh entry (a re-opened stream), then eventsCh.
	eventsCh    chan provider.Event
	extraCh     []<-chan provider.Event
	extraServed int
	eventsGate  <-chan struct{}
	// waitIdle makes WaitIdle report an idle agent loop and waitErr a probe
	// error; otherwise it blocks until ctx expires (a busy loop).
	waitIdle  bool
	waitErr   error
	lastSince string
	trace     *traceLog
	traceName string

	// fileErrors is consumed one entry per FileContent call.
	fileContent map[string][]byte
	fileErrors  map[string][]error
	fileCalls   map[string]int
	writes      map[string][]byte
	// writeErr fails every WriteFile when set.
	writeErr error
	// configs records every Configure call; configureErr fails them.
	configs      []provider.RunConfig
	configureErr error
}

func (s *fakeSession) SessionID() string { return s.id }

func (s *fakeSession) SendPrompt(_ context.Context, text string) (string, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return "", provider.ErrSessionClosed
	}
	s.prompts = append(s.prompts, text)
	n := len(s.prompts)
	var sendErr error
	if n-1 < len(s.sendErrs) {
		sendErr = s.sendErrs[n-1]
	}
	hook := s.onSend
	trace, traceName := s.trace, s.traceName
	id := fmt.Sprintf("%s-msg-%d", s.id, n)
	s.mu.Unlock()

	if trace != nil {
		trace.add("prompt:" + traceName)
	}
	if hook != nil {
		hook(text)
	}
	if sendErr != nil {
		return "", sendErr
	}
	return id, nil
}

func (s *fakeSession) Events(ctx context.Context, sinceID string) (<-chan provider.Event, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, provider.ErrSessionClosed
	}
	s.lastSince = sinceID
	s.eventCalls++
	s.sinceIDs = append(s.sinceIDs, sinceID)
	call := s.eventCalls
	if call <= len(s.eventsErrs) && s.eventsErrs[call-1] != nil {
		s.mu.Unlock()
		return nil, s.eventsErrs[call-1]
	}
	var evs []provider.Event
	switch {
	case call <= len(s.eventScripts):
		evs = append([]provider.Event(nil), s.eventScripts[call-1]...)
	case s.events != nil:
		evs = append([]provider.Event(nil), s.events...)
	}
	if s.eventsCh != nil && call > len(s.eventScripts) {
		// eventsCh serves the first such call; each later call gets the next
		// extraCh entry (scripting a re-opened stream) until exhausted.
		var ch <-chan provider.Event = s.eventsCh
		if call > 1 && s.extraServed < len(s.extraCh) {
			ch = s.extraCh[s.extraServed]
			s.extraServed++
		}
		s.mu.Unlock()
		return ch, nil
	}
	if evs == nil {
		if s.defaultSeq == 0 {
			s.defaultSeq = time.Now().UnixNano()
		}
		s.defaultSeq++
		evs = []provider.Event{{ID: strconv.FormatInt(s.defaultSeq, 10), Kind: provider.EventTurnEnd}}
	}
	gate := s.eventsGate
	trace, traceName := s.trace, s.traceName
	s.mu.Unlock()

	ch := make(chan provider.Event)
	go func() {
		defer close(ch)
		if gate != nil {
			select {
			case <-ctx.Done():
				return
			case <-gate:
			}
		}
		for _, ev := range evs {
			// Trace turn_end before delivery so the order is deterministic.
			if trace != nil && ev.Kind == provider.EventTurnEnd {
				trace.add("end:" + traceName)
			}
			select {
			case <-ctx.Done():
				return
			case ch <- ev:
			}
		}
	}()
	return ch, nil
}

func (s *fakeSession) eventCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.eventCalls
}

func (s *fakeSession) LatestEventID(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", provider.ErrSessionClosed
	}
	s.latestCalls++
	if s.latestErr != nil {
		return "", s.latestErr
	}
	return s.latestID, nil
}

func (s *fakeSession) History(_ context.Context) ([]provider.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, provider.ErrSessionClosed
	}
	if s.historyErr != nil {
		return nil, s.historyErr
	}
	return append([]provider.Message(nil), s.history...), nil
}

func (s *fakeSession) Abort(_ context.Context) error {
	s.mu.Lock()
	s.aborts++
	closed := s.closed
	err := s.abortErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if closed {
		return provider.ErrSessionClosed
	}
	return nil
}

func (s *fakeSession) abortCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.aborts
}

func (s *fakeSession) FileContent(_ context.Context, path string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, provider.ErrSessionClosed
	}
	if s.fileCalls == nil {
		s.fileCalls = map[string]int{}
	}
	s.fileCalls[path]++
	if errs := s.fileErrors[path]; len(errs) > 0 {
		err := errs[0]
		s.fileErrors[path] = errs[1:]
		if err != nil {
			return nil, err
		}
	}
	data, ok := s.fileContent[path]
	if !ok {
		// Written files are readable back (writes land in the same fake
		// workspace); anything else mirrors a fresh workspace.
		if w, ok := s.writes[path]; ok {
			return w, nil
		}
		return nil, fmt.Errorf("fakeSession: no scripted file content for %q: %w", path, provider.ErrFileUnavailable)
	}
	return data, nil
}

func (s *fakeSession) fileCallsFor(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fileCalls[path]
}

func (s *fakeSession) WriteFile(_ context.Context, path string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return provider.ErrSessionClosed
	}
	if s.writeErr != nil {
		return s.writeErr
	}
	if s.writes == nil {
		s.writes = map[string][]byte{}
	}
	s.writes[path] = append([]byte(nil), data...)
	return nil
}

func (s *fakeSession) Configure(_ context.Context, cfg provider.RunConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return provider.ErrSessionClosed
	}
	if s.configureErr != nil {
		return s.configureErr
	}
	s.configs = append(s.configs, cfg)
	return nil
}

// lastConfig is the RunConfig of the most recent Configure call.
func (s *fakeSession) lastConfig(t *testing.T) provider.RunConfig {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.NotEmpty(t, s.configs, "Configure must be called")
	return s.configs[len(s.configs)-1]
}

func (s *fakeSession) writtenFile(path string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.writes[path]
	return data, ok
}

func (s *fakeSession) totalFileCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, n := range s.fileCalls {
		total += n
	}
	return total
}

func (s *fakeSession) WaitIdle(ctx context.Context) error {
	s.mu.Lock()
	closed := s.closed
	waitIdle := s.waitIdle
	waitErr := s.waitErr
	s.mu.Unlock()
	if closed {
		return provider.ErrSessionClosed
	}
	if waitIdle {
		return nil
	}
	if waitErr != nil {
		return waitErr
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *fakeSession) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *fakeSession) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *fakeSession) promptSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.prompts...)
}

func (s *fakeSession) promptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.prompts)
}

func (s *fakeSession) resetPrompts() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prompts = nil
}

type fakeProvider struct {
	mu          sync.Mutex
	sess        *fakeSession
	startCalls  int
	attachCalls int
	startErr    error
	// startErrs and attachErrs are indexed by call; beyond them startErr and
	// attachErr apply.
	startErrs  []error
	attachErr  error
	attachErrs []error
	startOpts  []provider.SessionOpts
	attachIDs  []string
}

func (p *fakeProvider) Name() string { return "fake" }

// liveSession replaces a closed session with a fresh handle that keeps the
// same session ID.
func (p *fakeProvider) liveSession() *fakeSession {
	if p.sess == nil {
		p.sess = &fakeSession{id: "sess-1"}
	}
	if p.sess.isClosed() {
		id := p.sess.id
		if id == "" {
			id = "sess-1"
		}
		p.sess = &fakeSession{id: id}
	}
	return p.sess
}

func (p *fakeProvider) Start(_ context.Context, opts provider.SessionOpts) (provider.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.startCalls++
	p.startOpts = append(p.startOpts, opts)
	if n := p.startCalls - 1; n < len(p.startErrs) && p.startErrs[n] != nil {
		return nil, p.startErrs[n]
	}
	if p.startErr != nil {
		return nil, p.startErr
	}
	return p.liveSession(), nil
}

func (p *fakeProvider) Attach(_ context.Context, sessionID string) (provider.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attachCalls++
	p.attachIDs = append(p.attachIDs, sessionID)
	if n := p.attachCalls - 1; n < len(p.attachErrs) && p.attachErrs[n] != nil {
		return nil, p.attachErrs[n]
	}
	if p.attachErr != nil {
		return nil, p.attachErr
	}
	return p.liveSession(), nil
}

func (p *fakeProvider) counts() (start, attach int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.startCalls, p.attachCalls
}

// fakeMultica records every Multica call. Unwired methods panic through the
// nil embedded Client, so an unexpected call fails loudly.
type fakeMultica struct {
	multicaclient.Client
	mu          sync.Mutex
	transcripts []postedTranscript

	// postErrs is indexed by attempt.
	postCalls int
	postErrs  []error

	heartbeats  int
	heartbeatCh chan struct{}

	failed     []multicaclient.Task
	pinned     []string
	canceled   []multicaclient.Task
	claimQueue []multicaclient.Task
	claimCh    chan struct{}
	// failCtxErrs records ctx.Err() at each FailTask call.
	failCtxErrs []error

	// An empty taskStatus reads as "running".
	taskStatus      string
	taskStatusErr   error
	taskStatusCalls int

	// Issue and squad surfaces. Zero values succeed; hydration defaults to
	// revision 7, status in_progress.
	setStatuses         []issueStatusCall
	setStatusErr        error
	comments            []postedComment
	postCommentCalls    int
	postCommentOutcomes []multicaclient.TriggerOutcome
	postCommentErr      error
	evaluations         []multicaclient.Evaluation
	evaluationCalls     int
	evaluationErr       error
	completions         []taskCompletion
	completionCalls     int
	completeErr         error
	hydrateCalls        int
	hydrateErr          error
	hydrateRevision     string
	hydrateStatus       string

	// Attachment and artifact surfaces.
	attachmentMeta     map[string]multicaclient.AttachmentRef
	attachmentData     map[string][]byte
	attachmentGetErr   map[string]error
	attachmentFetchErr map[string]error
	attachmentGets     int
	attachmentFetches  int
	// resolveHook runs inside GetAttachment.
	resolveHook func()
	uploads     []uploadCall
	uploadCalls int
	uploadErrs  []error
	uploadID    string

	modelReports []modelReport
	usageReports []usageReport
	usageErr     error
	heartbeatAck multicaclient.HeartbeatAck
	heartbeatErr error
	// runtimes default to rt-test, serving profile "default"; heartbeatErrs
	// fail one runtime's heartbeat.
	runtimes      []multicaclient.RegisteredRuntime
	heartbeatErrs map[string]error
	// skillBundles scripts ResolveSkillBundle by ref id.
	skillBundles map[string]multicaclient.Skill

	// supplements scripts ClaimSupplement; supplementErr fails every claim.
	// supplementClaimed is signaled, without blocking, after each claim.
	// supplementDeadline is the last claim's context deadline.
	supplements        []multicaclient.Supplement
	supplementErr      error
	supplementClaims   int
	supplementClaimed  chan struct{}
	supplementDeadline time.Time
	supplementAcks     []supplementAck
}

type uploadCall struct {
	task multicaclient.Task
	name string
	data []byte
}

type issueStatusCall struct {
	task     multicaclient.Task
	status   string
	revision string
}

type postedComment struct {
	task multicaclient.Task
	body string
}

type taskCompletion struct {
	task   multicaclient.Task
	output string
}

type postedTranscript struct {
	task multicaclient.Task
	msg  multicaclient.TranscriptMessage
}

func (f *fakeMultica) PostTranscript(_ context.Context, task multicaclient.Task, msg multicaclient.TranscriptMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.postCalls++
	if n := f.postCalls - 1; n < len(f.postErrs) && f.postErrs[n] != nil {
		return f.postErrs[n]
	}
	f.transcripts = append(f.transcripts, postedTranscript{task: task, msg: msg})
	return nil
}

func (f *fakeMultica) transcriptSnapshot() []postedTranscript {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]postedTranscript(nil), f.transcripts...)
}

func (f *fakeMultica) transcriptPosts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.postCalls
}

func (f *fakeMultica) Heartbeat(_ context.Context) ([]multicaclient.RuntimeHeartbeat, error) {
	f.mu.Lock()
	f.heartbeats++
	var beats []multicaclient.RuntimeHeartbeat
	for _, rt := range f.runtimeList() {
		beats = append(beats, multicaclient.RuntimeHeartbeat{RuntimeID: rt.ID, Ack: f.heartbeatAck, Err: cmp.Or(f.heartbeatErrs[rt.ID], f.heartbeatErr)})
	}
	ch := f.heartbeatCh
	f.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return beats, nil
}

func (f *fakeMultica) RuntimeID() string { return "rt-test" }

func (f *fakeMultica) Runtimes() []multicaclient.RegisteredRuntime {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runtimeList()
}

func (f *fakeMultica) runtimeList() []multicaclient.RegisteredRuntime {
	if f.runtimes == nil {
		return []multicaclient.RegisteredRuntime{{ID: "rt-test", Profile: "default", Provider: "opencode"}}
	}
	return slices.Clone(f.runtimes)
}

func (f *fakeMultica) ReportModelList(_ context.Context, runtimeID, requestID string, models []multicaclient.ModelEntry, supported bool, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modelReports = append(f.modelReports, modelReport{runtimeID: runtimeID, requestID: requestID, models: models, supported: supported, errMsg: errMsg})
	return nil
}

type usageReport struct {
	task     multicaclient.Task
	entries  []multicaclient.UsageEntry
	snapshot bool
}

func (f *fakeMultica) ReportUsage(_ context.Context, task multicaclient.Task, usage []multicaclient.UsageEntry, snapshot bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usageReports = append(f.usageReports, usageReport{task: task, entries: usage, snapshot: snapshot})
	return f.usageErr
}

type modelReport struct {
	runtimeID string
	requestID string
	models    []multicaclient.ModelEntry
	supported bool
	errMsg    string
}

func (f *fakeMultica) ResolveSkillBundle(_ context.Context, _ multicaclient.Task, ref multicaclient.SkillRef) (multicaclient.Skill, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if bundle, ok := f.skillBundles[ref.ID]; ok {
		return bundle, nil
	}
	return multicaclient.Skill{}, errors.New("no bundle scripted")
}

func (f *fakeMultica) heartbeatCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.heartbeats
}

func (f *fakeMultica) FailTask(ctx context.Context, task multicaclient.Task, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed = append(f.failed, task)
	f.failCtxErrs = append(f.failCtxErrs, ctx.Err())
	return nil
}

func (f *fakeMultica) PinTaskSession(_ context.Context, task multicaclient.Task) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pinned = append(f.pinned, task.SessionID)
	return nil
}

func (f *fakeMultica) failCtxErr(n int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n >= len(f.failCtxErrs) {
		return fmt.Errorf("no FailTask call #%d recorded", n+1)
	}
	return f.failCtxErrs[n]
}

func (f *fakeMultica) CancelAck(_ context.Context, task multicaclient.Task) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceled = append(f.canceled, task)
	return nil
}

func (f *fakeMultica) TaskStatus(_ context.Context, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.taskStatusCalls++
	if f.taskStatusErr != nil {
		return "", f.taskStatusErr
	}
	if f.taskStatus == "" {
		return "running", nil
	}
	return f.taskStatus, nil
}

func (f *fakeMultica) setTaskStatus(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.taskStatus = status
}

func (f *fakeMultica) cancelAckSnapshot() []multicaclient.Task {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]multicaclient.Task(nil), f.canceled...)
}

func (f *fakeMultica) statusPollCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.taskStatusCalls
}

func (f *fakeMultica) failedSnapshot() []multicaclient.Task {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]multicaclient.Task(nil), f.failed...)
}

func (f *fakeMultica) SetIssueStatus(_ context.Context, task multicaclient.Task, status, revisionMarker string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if task.AuthToken == "" {
		return multicaclient.ErrTaskCredentialRequired
	}
	f.setStatuses = append(f.setStatuses, issueStatusCall{task: task, status: status, revision: revisionMarker})
	return f.setStatusErr
}

func (f *fakeMultica) statusSnapshot() []issueStatusCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]issueStatusCall(nil), f.setStatuses...)
}

func (f *fakeMultica) PostComment(_ context.Context, task multicaclient.Task, body string) ([]multicaclient.TriggerOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if task.AuthToken == "" {
		return nil, multicaclient.ErrTaskCredentialRequired
	}
	f.postCommentCalls++
	f.comments = append(f.comments, postedComment{task: task, body: body})
	if f.postCommentErr != nil {
		return nil, f.postCommentErr
	}
	return append([]multicaclient.TriggerOutcome(nil), f.postCommentOutcomes...), nil
}

func (f *fakeMultica) postCommentAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.postCommentCalls
}

func (f *fakeMultica) commentSnapshot() []postedComment {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]postedComment(nil), f.comments...)
}

func (f *fakeMultica) RecordSquadEvaluation(_ context.Context, task multicaclient.Task, eval multicaclient.Evaluation) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if task.AuthToken == "" {
		return multicaclient.ErrTaskCredentialRequired
	}
	f.evaluationCalls++
	if f.evaluationErr != nil {
		return f.evaluationErr
	}
	f.evaluations = append(f.evaluations, eval)
	return nil
}

func (f *fakeMultica) evaluationAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.evaluationCalls
}

func (f *fakeMultica) evaluationSnapshot() []multicaclient.Evaluation {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]multicaclient.Evaluation(nil), f.evaluations...)
}

func (f *fakeMultica) CompleteTask(_ context.Context, task multicaclient.Task, output string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completionCalls++
	if f.completeErr != nil {
		return f.completeErr
	}
	f.completions = append(f.completions, taskCompletion{task: task, output: output})
	return nil
}

func (f *fakeMultica) completionAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.completionCalls
}

func (f *fakeMultica) completionSnapshot() []taskCompletion {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]taskCompletion(nil), f.completions...)
}

func (f *fakeMultica) HydrateIssue(_ context.Context, task multicaclient.Task) (multicaclient.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hydrateCalls++
	if task.AuthToken == "" {
		return task, multicaclient.ErrTaskCredentialRequired
	}
	if f.hydrateErr != nil {
		return task, f.hydrateErr
	}
	revision := f.hydrateRevision
	if revision == "" {
		revision = "7"
	}
	status := f.hydrateStatus
	if status == "" {
		status = "in_progress"
	}
	task.IssueRevision = revision
	task.IssueStatus = status
	return task, nil
}

func (f *fakeMultica) hydrateCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hydrateCalls
}

func (f *fakeMultica) GetAttachment(_ context.Context, task multicaclient.Task, id string) (multicaclient.AttachmentRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attachmentGets++
	if task.AuthToken == "" {
		return multicaclient.AttachmentRef{}, multicaclient.ErrTaskCredentialRequired
	}
	if hook := f.resolveHook; hook != nil {
		hook()
	}
	if err := f.attachmentGetErr[id]; err != nil {
		return multicaclient.AttachmentRef{}, err
	}
	ref, ok := f.attachmentMeta[id]
	if !ok {
		return multicaclient.AttachmentRef{}, &multicaclient.APIError{
			Status: http.StatusNotFound, Method: http.MethodGet, Path: "/api/attachments/" + id,
		}
	}
	return ref, nil
}

func (f *fakeMultica) FetchAttachment(_ context.Context, task multicaclient.Task, ref multicaclient.AttachmentRef) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attachmentFetches++
	if task.AuthToken == "" {
		return nil, multicaclient.ErrTaskCredentialRequired
	}
	if err := f.attachmentFetchErr[ref.ID]; err != nil {
		return nil, err
	}
	data, ok := f.attachmentData[ref.ID]
	if !ok {
		return nil, &multicaclient.APIError{
			Status: http.StatusNotFound, Method: http.MethodGet, Path: "/api/attachments/" + ref.ID + "/download",
		}
	}
	if int64(len(data)) > 5<<20 {
		return nil, multicaclient.ErrAttachmentOversize
	}
	return append([]byte(nil), data...), nil
}

func (f *fakeMultica) UploadAttachment(_ context.Context, task multicaclient.Task, name string, data []byte) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploadCalls++
	f.uploads = append(f.uploads, uploadCall{task: task, name: name, data: append([]byte(nil), data...)})
	if task.AuthToken == "" {
		return "", multicaclient.ErrTaskCredentialRequired
	}
	if n := f.uploadCalls - 1; n < len(f.uploadErrs) && f.uploadErrs[n] != nil {
		return "", f.uploadErrs[n]
	}
	if f.uploadID == "" {
		return "", nil
	}
	return f.uploadID, nil
}

func (f *fakeMultica) uploadSnapshot() []uploadCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uploadCall(nil), f.uploads...)
}

func (f *fakeMultica) uploadAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.uploadCalls
}

// ClaimLoop hands the queued tasks to the handler one by one.
func (f *fakeMultica) ClaimLoop(ctx context.Context, handle func(context.Context, multicaclient.Task) error) error {
	f.mu.Lock()
	tasks := append([]multicaclient.Task(nil), f.claimQueue...)
	f.mu.Unlock()
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if f.claimCh != nil {
			f.claimCh <- struct{}{}
		}
		if err := handle(ctx, task); err != nil {
			return err
		}
	}
	return nil
}

type harness struct {
	store *journal.SQLiteStore
	prov  *fakeProvider
	mc    *fakeMultica
	creds *fakeCredentials
	cfg   config.Config
}

type secretWrite struct {
	namespace string
	name      string
	key       string
	value     string
	ctxErr    error
}

type secretDelete struct {
	namespace string
	name      string
	ctxErr    error
}

type fakeCredentials struct {
	mu      sync.Mutex
	writes  []secretWrite
	deletes []secretDelete
	err     error
	delErr  error
	// getErr fails every GetSecret.
	getErr error
}

func (f *fakeCredentials) EnsureSecret(ctx context.Context, ns, name, key, value string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.writes = append(f.writes, secretWrite{namespace: ns, name: name, key: key, value: value, ctxErr: ctx.Err()})
	return nil
}

func (f *fakeCredentials) GetSecret(_ context.Context, ns, name, key string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return "", f.getErr
	}
	for _, w := range slices.Backward(f.writes) {
		if w.namespace == ns && w.name == name && w.key == key {
			return w.value, nil
		}
	}
	return "", fmt.Errorf("kube: get secret %s/%s: %w", ns, name, kube.ErrNotFound)
}

func (f *fakeCredentials) EnsureSecretIfKeyAbsent(ctx context.Context, ns, name, key, value string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return "", false, f.err
	}
	for _, w := range slices.Backward(f.writes) {
		if w.namespace == ns && w.name == name && w.key == key {
			return w.value, true, nil
		}
	}
	f.writes = append(f.writes, secretWrite{namespace: ns, name: name, key: key, value: value, ctxErr: ctx.Err()})
	return "", false, nil
}

func (f *fakeCredentials) DeleteSecret(ctx context.Context, ns, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.delErr != nil {
		return f.delErr
	}
	f.deletes = append(f.deletes, secretDelete{namespace: ns, name: name, ctxErr: ctx.Err()})
	return nil
}

func (f *fakeCredentials) deleteSnapshot() []secretDelete {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]secretDelete(nil), f.deletes...)
}

func (f *fakeCredentials) writeSnapshot() []secretWrite {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]secretWrite(nil), f.writes...)
}

func (f *fakeCredentials) lastWrite() (secretWrite, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.writes) == 0 {
		return secretWrite{}, false
	}
	return f.writes[len(f.writes)-1], true
}

// expectedTaskPrompt is the task-turn prompt HandleTask submits for task.
func expectedTaskPrompt(cfg config.Config, task multicaclient.Task) string {
	prompt := multicaclient.ComposePrompt(task)
	if notes := envNotes(cfg.Profiles["default"], task.Kind); notes != "" {
		prompt += "\n\n" + notes
	}
	return prompt
}

func testConfig() config.Config {
	cfg := config.Config{
		Profiles: map[string]config.Profile{
			"default": {
				Model:  "model-a",
				Agents: []string{"build"},
				// Locked keeps the derived rules to the credential rules.
				NetworkProfile: config.NetworkProfileLocked,
			},
		},
	}
	// The Multica host rule keeps the derived rule set non-empty.
	cfg.Multica.ServerURL = "https://multica.example.com"
	cfg.AX.RunDeadline = time.Hour
	cfg.Credentials.Namespace = "creds"
	cfg.AX.TaskMemoryMB = 2048
	cfg.AX.TaskCPUMillis = 2000
	cfg.AX.TaskImage = "repo@sha256:" + strings.Repeat("0", 64)
	cfg.AX.ServerEndpoint = "ax:8080"
	cfg.AX.Atespace = "ate-ax"
	return cfg
}

func newHarness(t *testing.T, cfg config.Config) *harness {
	t.Helper()
	store, err := journal.NewSQLite(filepath.Join(t.TempDir(), "journal.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	return &harness{
		store: store,
		prov:  &fakeProvider{sess: &fakeSession{id: "sess-1"}},
		mc: &fakeMultica{
			attachmentMeta:     map[string]multicaclient.AttachmentRef{},
			attachmentData:     map[string][]byte{},
			attachmentGetErr:   map[string]error{},
			attachmentFetchErr: map[string]error{},
			uploadID:           "att-uploaded",
		},
		creds: &fakeCredentials{},
		cfg:   cfg,
	}
}

func (h *harness) orchestrator(sub ax.Client) *Orchestrator {
	o := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		AX:          sub,
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
	// The fake WaitIdle blocks until the probe expires when the loop is busy.
	o.recoveredTurnWait = 10 * time.Millisecond
	o.newTaskStartWindow = 0
	return o
}

// runFingerprintFor computes the fingerprint, rules and task shape HandleTask
// derives for task.
func (h *harness) runFingerprintFor(t *testing.T, orch *Orchestrator, profileName string, task multicaclient.Task) (string, []*ateapipb.EgressRule, taskShape) {
	t.Helper()
	profile := h.cfg.Profiles[profileName]
	_, _, binding, live, err := orch.resolveProfile(task.AgentID, task.RuntimeID)
	require.NoError(t, err)
	rules, err := orch.deriveGatewayRules(context.Background(), taskName(task), profileName, profile, binding, task.AgentID)
	require.NoError(t, err)
	shape, _, err := taskShapeFor(live, profileName, rules)
	require.NoError(t, err)
	fp := runFingerprint(profileName, profile, live, shape, rules, task.Repos)
	return fp, rules, shape
}

func newRecAX() *recAX {
	return &recAX{Client: axtest.New(), failOn: map[string]error{}}
}

// seedTask creates a suspended task in the fake, bypassing any recAX so the
// call log stays clean.
func seedTask(t *testing.T, sub ax.Client, cfg config.Config, name string) *v1.Task {
	t.Helper()
	if rec, ok := sub.(*recAX); ok {
		sub = rec.Client
	}
	created, err := sub.CreateTask(context.Background(), &v1.Task{
		Metadata: &v1.ObjectMeta{Atespace: cfg.AX.Atespace, Name: name},
	})
	require.NoError(t, err)
	return created
}

func taskState(t *testing.T, sub ax.Client, cfg config.Config, name string) v1.TaskState {
	t.Helper()
	got, err := sub.GetTask(context.Background(), cfg.AX.Atespace, name)
	require.NoError(t, err)
	return got.GetStatus().GetState()
}

func issueTask() multicaclient.Task {
	return multicaclient.Task{
		RunID:       "run-1",
		TaskID:      "task-1",
		RuntimeID:   "rt-test",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		Kind:        "issue",
		IssueID:     "issue-1",
		IssueTitle:  "Fix the thing",
		Repos:       []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:   "mat_supersecret",
	}
}

// taskName is the task name HandleTask derives for task under testConfig's
// runtime identity.
func taskName(task multicaclient.Task) string {
	name, _, err := taskNameFor(testRuntimeKey, task)
	if err != nil {
		panic(err)
	}
	return name
}

var testRuntimeKey = ax.RuntimeKey("", "")

func seedRun(t *testing.T, h *harness, task multicaclient.Task, fingerprint, providerSessionID string) journal.Run {
	t.Helper()
	r := journal.Run{
		ID:                task.RunID,
		TaskID:            task.TaskID,
		Kind:              journal.RunKind(task.Kind),
		WorkspaceID:       task.WorkspaceID,
		AgentID:           task.AgentID,
		Profile:           "default",
		Fingerprint:       fingerprint,
		ActorName:         taskName(task),
		ProviderSessionID: providerSessionID,
		Payload:           json.RawMessage(`{}`),
		Deadline:          time.Now().UTC().Add(time.Hour),
		Status:            statusClaimed,
	}
	require.NoError(t, h.store.CreateRun(context.Background(), r))
	return r
}

func TestHandleTask_FreshTaskFlow(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Nil(t, r.PendingSubmit)
	require.Equal(t, taskName(task), r.ActorName)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	fp, _, _ := h.runFingerprintFor(t, orch, "default", task)
	require.Equal(t, fp, r.Fingerprint)
	require.True(t, r.BootstrapDone)

	calls := strings.Join(sub.callSnapshot(), ",")
	for _, want := range []string{"GetGateway", "CreateGateway", "CreateTask", "ResumeTask", "SuspendTask"} {
		require.Contains(t, calls, want)
	}
	require.NotContains(t, calls, "DeleteTask")
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	require.Equal(t, expectedTaskPrompt(h.cfg, task), prompts[1])

	require.NotContains(t, string(r.Payload), task.AuthToken)
	require.NotContains(t, string(r.Payload), "AuthToken")
}

// sameChatRuns builds an orchestrator whose first session blocks its stream on
// the returned gate, plus two runs that map to the same chat task.
func sameChatRuns(t *testing.T, h *harness) (*Orchestrator, *traceLog, chan struct{}, multicaclient.Task, multicaclient.Task) {
	t.Helper()
	trace := newTraceLog()
	gate := make(chan struct{})
	first := &fakeSession{
		id: "sess-1", trace: trace, traceName: "first", eventsGate: gate,
		events: []provider.Event{turnEnd("1")},
	}
	second := &fakeSession{
		id: "sess-2", trace: trace, traceName: "second",
		events: []provider.Event{turnEnd("1")},
	}
	prov := &scriptedProvider{sessions: []provider.Session{first, second}}
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		AX:          newRecAX(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return prov, nil },
		Cfg:         h.cfg,
	})
	newRun := func(id string) multicaclient.Task {
		return multicaclient.Task{
			RunID: "run-" + id, TaskID: "task-" + id, WorkspaceID: "ws-1",
			AgentID: "agent-1", RuntimeID: "rt-test", Kind: "chat", ChatSessionID: "chat-1",
			AuthToken: "mat_supersecret",
		}
	}
	return orch, trace, gate, newRun("a"), newRun("b")
}

func awaitRun(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("run did not finish")
		return nil
	}
}

// Runs that map to one task would otherwise share its provider session and
// clobber each other's teardown, so the second run is not even journaled until
// the first completes.
func TestHandleTask_SameActorTasksAreSerialized(t *testing.T) {
	h := newHarness(t, testConfig())
	orch, trace, gate, taskA, taskB := sameChatRuns(t, h)

	doneA := make(chan error, 1)
	go func() { doneA <- orch.HandleTask(context.Background(), taskA) }()
	waitForTrace(t, trace, "prompt:first")

	doneB := make(chan error, 1)
	go func() { doneB <- orch.HandleTask(context.Background(), taskB) }()

	require.Never(t, func() bool { return len(trace.snapshot()) > 1 },
		100*time.Millisecond, 10*time.Millisecond,
		"the second run must not start while the first holds the task lock")
	_, err := h.store.Run(context.Background(), taskB.RunID)
	require.Error(t, err, "the second run must not be journaled before the first completes")

	close(gate)
	require.NoError(t, awaitRun(t, doneA))
	require.NoError(t, awaitRun(t, doneB))
	require.Equal(t,
		[]string{"prompt:first", "end:first", "prompt:second", "end:second"},
		trace.snapshot())
}

// A run whose context expires while it waits for the task lock fails at its
// own deadline instead of pinning its concurrency slot behind the holder.
func TestHandleTask_ActorLockWaitHonorsDeadline(t *testing.T) {
	h := newHarness(t, testConfig())
	orch, trace, gate, taskA, taskB := sameChatRuns(t, h)

	doneA := make(chan error, 1)
	go func() { doneA <- orch.HandleTask(context.Background(), taskA) }()
	waitForTrace(t, trace, "prompt:first")

	doneB := make(chan error, 1)
	bctx, cancelB := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelB()
	go func() { doneB <- orch.HandleTask(bctx, taskB) }()

	select {
	case err := <-doneB:
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Contains(t, err.Error(), "wait for task")
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter returned only after the holder finished")
	}
	require.Less(t, len(trace.snapshot()), 2, "the expired waiter never touched the shared task")

	close(gate)
	require.NoError(t, awaitRun(t, doneA))
	_, err := h.store.Run(context.Background(), taskB.RunID)
	require.Error(t, err, "the waiter expired before the run was journaled")
}

// ensureForTest drives ensureTask with the task shape, rules and fingerprint
// HandleTask would derive.
func (o *Orchestrator) ensureForTest(ctx context.Context, t *testing.T, r *journal.Run, task multicaclient.Task) (provider.Session, bool, error) {
	t.Helper()
	profileName, profile, binding, live, err := o.resolveProfile(task.AgentID, task.RuntimeID)
	require.NoError(t, err)
	rules, err := o.deriveGatewayRules(ctx, r.ActorName, profileName, profile, binding, task.AgentID)
	require.NoError(t, err)
	shape, _, err := taskShapeFor(live, profileName, rules)
	require.NoError(t, err)
	fp := runFingerprint(profileName, profile, live, shape, rules, task.Repos)
	return o.ensureTask(ctx, r, task, profile, shape, rules, fp)
}

// existingTask seeds a journaled run and a suspended AX task for issueTask().
// A matchingFP seeds the current fingerprint, otherwise a stale one.
func existingTask(t *testing.T, h *harness, sub ax.Client, orch *Orchestrator, matchingFP bool, sessionID string) (multicaclient.Task, journal.Run) {
	t.Helper()
	task := issueTask()
	fp := "stale-fingerprint"
	if matchingFP {
		fp, _, _ = h.runFingerprintFor(t, orch, "default", task)
	}
	r := seedRun(t, h, task, fp, sessionID)
	seedTask(t, sub, h.cfg, taskName(task))
	return task, r
}

var recreateCalls = []string{"GetTask", "DeleteTask", "DeleteGateway", "GetGateway", "CreateGateway", "CreateTask", "ResumeTask"}

func TestEnsureTask_ResumeOnFingerprintMatch(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task, r := existingTask(t, h, sub, orch, true, "sess-existing")
	sub.failOn["CreateTask"] = errors.New("must not create task")

	sess, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.False(t, fresh)
	require.Equal(t, "sess-1", sess.SessionID())

	start, attach := h.prov.counts()
	require.Equal(t, 0, start)
	require.Equal(t, 1, attach)
	require.Equal(t, []string{"sess-existing"}, h.prov.attachIDs)
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, taskName(task)))
	require.Zero(t, h.prov.sess.promptCount(), "resumed tasks are not bootstrapped")
}

func TestEnsureTask_FingerprintMismatch(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task, r := existingTask(t, h, sub, orch, false, "")

	_, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.True(t, fresh)
	require.Equal(t, recreateCalls, sub.callSnapshot())
	require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, taskName(task)))
}

func TestEnsureTask_TerminalTaskIsRecreated(t *testing.T) {
	terminal := map[string]func(ctx context.Context, f *axtest.FakeClient, atespace, name string) error{
		"crashed": func(ctx context.Context, f *axtest.FakeClient, atespace, name string) error {
			return f.CrashTask(ctx, atespace, name)
		},
		"completed": func(ctx context.Context, f *axtest.FakeClient, atespace, name string) error {
			return f.SetTaskState(ctx, atespace, name, v1.TaskState_TASK_STATE_COMPLETED)
		},
		"cancelled": func(ctx context.Context, f *axtest.FakeClient, atespace, name string) error {
			return f.SetTaskState(ctx, atespace, name, v1.TaskState_TASK_STATE_CANCELLED)
		},
	}
	for name, makeTerminal := range terminal {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			base := axtest.New()
			sub := &recAX{Client: base, failOn: map[string]error{}}
			orch := h.orchestrator(sub)
			task, r := existingTask(t, h, sub, orch, true, "sess-1")
			require.NoError(t, makeTerminal(context.Background(), base, h.cfg.AX.Atespace, taskName(task)))

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, fresh, err := orch.ensureForTest(ctx, t, &r, task)
			require.NoError(t, err)
			require.True(t, fresh, "a terminal task is recreated with a fresh workspace")
			require.Equal(t, recreateCalls, sub.callSnapshot())
			require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, taskName(task)))
		})
	}
}

func TestEnsureTask_AttachFallsBackToStart(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task, r := existingTask(t, h, sub, orch, true, "sess-gone")
	// A definitively gone session is not retried.
	h.prov.attachErrs = []error{fmt.Errorf("session expired: %w", provider.ErrSessionGone)}

	sess, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.True(t, fresh, "a lost provider session needs a fresh session and bootstrap")
	require.Equal(t, "sess-1", sess.SessionID())

	start, attach := h.prov.counts()
	require.Equal(t, 1, attach)
	require.Equal(t, 1, start)
	require.NotContains(t, sub.callSnapshot(), "CreateTask", "the task itself is resumed")
	require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, taskName(task)))
}

// An agent server that exited leaves its task WORKING, so a WORKING task whose
// agent server stays unreachable is suspended and resumed on its disk; a
// resumed one is not.
func TestEnsureTask_UnreachableAgentServer(t *testing.T) {
	for _, working := range []bool{true, false} {
		t.Run(fmt.Sprintf("working=%v", working), func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			orch.attachBackoff = time.Millisecond
			task, r := existingTask(t, h, sub, orch, true, "sess-1")
			if working {
				_, err := sub.Client.ResumeTask(context.Background(), h.cfg.AX.Atespace, taskName(task))
				require.NoError(t, err)
			}
			refused := errors.New("connection refused")
			if working {
				// One attach round fails; the restarted agent server answers.
				h.prov.attachErrs = []error{refused, refused, refused}
			} else {
				h.prov.attachErr = refused
			}

			sess, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
			require.NotContains(t, sub.callSnapshot(), "DeleteTask", "the workspace is kept")
			if !working {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.False(t, fresh, "the restarted task keeps its workspace")
			require.Equal(t, "sess-1", sess.SessionID(), "the journaled session survives the restart")
			require.Equal(t, []string{"GetTask", "ResumeTask", "SuspendTask", "GetTask", "ResumeTask"}, sub.callSnapshot())
		})
	}
}

// Transient session errors are retried with backoff and never degrade into a
// fresh session and re-clone.
func TestEnsureTask_TransientSessionErrorsRetried(t *testing.T) {
	cases := []struct {
		name       string
		sessionID  string
		script     func(p *fakeProvider, errs []error)
		wantStart  int
		wantAttach int
		// wantFresh: a run that had to start a new session owns an unknown
		// workspace and bootstraps it.
		wantFresh bool
	}{
		{
			name: "attach", sessionID: "sess-1",
			script:    func(p *fakeProvider, errs []error) { p.attachErrs = errs },
			wantStart: 0, wantAttach: 3,
		},
		{
			name:      "start of a booting agent server",
			script:    func(p *fakeProvider, errs []error) { p.startErrs = errs },
			wantStart: 3, wantAttach: 0, wantFresh: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			orch.attachBackoff = time.Millisecond
			task, r := existingTask(t, h, sub, orch, true, tc.sessionID)
			tc.script(h.prov, []error{errors.New("router returned HTTP 503"), errors.New("connection refused")})

			sess, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
			require.NoError(t, err)
			require.Equal(t, tc.wantFresh, fresh)
			require.Equal(t, "sess-1", sess.SessionID())
			start, attach := h.prov.counts()
			require.Equal(t, tc.wantStart, start)
			require.Equal(t, tc.wantAttach, attach)
		})
	}
}

// A new task's agent server may not be reachable yet, so session start keeps
// retrying within the window.
func TestEnsureTask_NewTaskStartRetriedWithinWindow(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	orch.newTaskStartWindow = time.Minute
	task, r := existingTask(t, h, sub, orch, false, "")
	h.prov.startErrs = slices.Repeat([]error{errors.New("router returned HTTP 503")}, 5)

	sess, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.True(t, fresh)
	require.Equal(t, "sess-1", sess.SessionID())
	start, _ := h.prov.counts()
	require.Equal(t, 6, start)
}

func TestFailedTaskKinds(t *testing.T) {
	failed := func(reason string, outcome *v1.TaskOutcome) *v1.Task {
		return &v1.Task{Status: &v1.TaskStatus{
			State:      v1.TaskState_TASK_STATE_FAILED,
			Outcome:    outcome,
			Conditions: []*v1.Condition{{Type: v1.ConditionReady, Status: "False", Reason: reason}},
		}}
	}
	for _, tc := range []struct {
		task                  *v1.Task
		provisioning, crashed bool
	}{
		{failed(v1.ReasonActorResumeFailed, nil), true, false},
		{failed(v1.ReasonGatewayBindingFailed, nil), true, false},
		{failed(v1.ReasonSandboxCrashed, nil), false, true},
		{failed(v1.ReasonActorNotFound, nil), false, false},
		{failed(v1.ReasonActorResumeFailed, &v1.TaskOutcome{ExitCode: 1}), false, false},
	} {
		reason := readyReason(tc.task)
		require.Equal(t, tc.provisioning, isProvisioningFailure(tc.task), reason)
		require.Equal(t, tc.crashed, isCrashedTask(tc.task), reason)
	}
}

// A task AX failed while provisioning, e.g. after a full pool outlasted the
// resume budget, is resumed with its workspace rather than recreated.
func TestEnsureTask_ProvisioningFailureResumes(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task, r := existingTask(t, h, sub, orch, true, "")
	fake := sub.Client.(*axtest.FakeClient)
	ctx := context.Background()
	require.NoError(t, fake.FailProvisioning(ctx, h.cfg.AX.Atespace, taskName(task)))
	// The gateway went missing, the provisioning failure AX would report.
	_ = fake.DeleteGateway(ctx, h.cfg.AX.Atespace, taskName(task))

	_, _, err := orch.ensureForTest(ctx, t, &r, task)
	require.NoError(t, err)
	require.Zero(t, fake.CallsOf("DeleteTask"), "the workspace is kept")
	_, err = fake.GetGateway(ctx, h.cfg.AX.Atespace, taskName(task))
	require.NoError(t, err, "the missing gateway is recreated before the resume")
	require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, taskName(task)))
}

func TestEnsureTask_ResumeTransientRetried(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			orch.taskSettleInterval = time.Millisecond
			task, r := existingTask(t, h, sub, orch, true, "")
			// More failures than a fixed handful of attempts would survive.
			failing := &resumeFailing{Client: sub.Client, code: code}
			failing.left.Store(8)
			sub.Client = failing

			_, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
			require.NoError(t, err, "a transient resume failure must be waited out")
			require.True(t, fresh, "no journaled session: the workspace is bootstrapped")
			require.Equal(t, int32(-1), failing.left.Load(), "eight failures, then one successful resume")
			require.Equal(t, v1.TaskState_TASK_STATE_WORKING, taskState(t, sub, h.cfg, taskName(task)))
		})
	}
}

func TestEnsureTask_ResumeRetryBudgetBounded(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.taskSettleInterval, orch.resumeRetryBudget = time.Millisecond, 20*time.Millisecond
	task, r := existingTask(t, h, sub, orch, true, "")
	failing := &resumeFailing{Client: sub.Client, code: codes.ResourceExhausted}
	failing.left.Store(1 << 30)
	sub.Client = failing

	_, _, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "a pool that stays full fails the run once the budget is spent")
}

// resumeFailing fails ResumeTask with code while left is positive.
type resumeFailing struct {
	ax.Client
	code codes.Code
	left atomic.Int32
}

func (r *resumeFailing) ResumeTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	if r.left.Add(-1) >= 0 {
		return nil, status.Error(r.code, "resume failed transiently")
	}
	return r.Client.ResumeTask(ctx, atespace, name)
}

// resumeOnceFailing fails the first ResumeTask with code.
type resumeOnceFailing struct {
	ax.Client
	code  codes.Code
	fired atomic.Bool
}

func (r *resumeOnceFailing) ResumeTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	if !r.fired.Swap(true) {
		return nil, status.Error(r.code, "resume failed transiently")
	}
	return r.Client.ResumeTask(ctx, atespace, name)
}

func TestEnsureTask_UnsettledTransitionalStateTimesOut(t *testing.T) {
	h := newHarness(t, testConfig())
	base := axtest.New()
	sub := &recAX{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.taskSettleInterval = time.Millisecond
	task, r := existingTask(t, h, sub, orch, true, "sess-1")
	base.SetSuspendingNext(1)
	_, err := base.SuspendTask(context.Background(), h.cfg.AX.Atespace, taskName(task))
	require.NoError(t, err)
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDING, taskState(t, sub, h.cfg, taskName(task)))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err = orch.ensureForTest(ctx, t, &r, task)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, err.Error(), "SUSPENDING")

	for _, call := range sub.callSnapshot() {
		require.Equal(t, "GetTask", call, "no lifecycle mutation while the task is transitional")
	}
	require.GreaterOrEqual(t, base.CallsOf("GetTask"), 2, "the task state must be polled while waiting")
}

// submitFixture seeds a run whose turn can be submitted directly.
func submitFixture(t *testing.T) (*harness, *recAX, *Orchestrator, journal.Run) {
	t.Helper()
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.submitInterval = time.Millisecond
	orch.submitAttempts = 3
	orch.submitWindow = time.Second
	task := issueTask()
	r := seedRun(t, h, task, "fp", "")
	seedTask(t, sub, h.cfg, r.ActorName)
	return h, sub, orch, r
}

func TestSubmitTurn_AmbiguousRecovered(t *testing.T) {
	h, _, orch, r := submitFixture(t)
	prompt := "do the work"
	h.prov.sess.sendErrs = []error{errors.New("router returned HTTP 503")}
	h.prov.sess.history = []provider.Message{{ID: "m1", Role: "user", Text: prompt, Timestamp: time.Now()}}

	require.NoError(t, orch.submitTurn(context.Background(), &r, h.prov.sess, prompt))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusStreaming, got.Status)
	require.Nil(t, got.PendingSubmit)
	require.Equal(t, 1, h.prov.sess.promptCount(), "an ambiguous submission is never resent")
}

// An identical prompt from an earlier turn, or an assistant message with the
// same text, never confirms an ambiguous submission.
func TestSubmitTurn_StalePromptDoesNotConfirm(t *testing.T) {
	h, _, orch, r := submitFixture(t)
	prompt := "do the work"
	h.prov.sess.sendErrs = []error{errors.New("router returned HTTP 503")}
	h.prov.sess.history = []provider.Message{
		{ID: "m1", Role: "user", Text: prompt, Timestamp: time.Now().Add(-time.Hour)},
		{ID: "m2", Role: "assistant", Text: prompt, Timestamp: time.Now()},
	}

	require.ErrorContains(t, orch.submitTurn(context.Background(), &r, h.prov.sess, prompt), "submission unconfirmed")
	require.Equal(t, 1, h.prov.sess.promptCount(), "an ambiguous submission is never resent")
}

// A send error with a live caller context is ambiguous, even when it wraps a
// deadline from the provider's own HTTP client; unconfirmed, it expires.
func TestSubmitTurn_AmbiguousNotFoundExpires(t *testing.T) {
	for name, sendErr := range map[string]error{
		"transport":        errors.New("transport failed"),
		"wrapped deadline": fmt.Errorf("http: %w", context.DeadlineExceeded),
	} {
		t.Run(name, func(t *testing.T) {
			h, sub, orch, r := submitFixture(t)
			h.prov.sess.sendErrs = []error{sendErr}

			require.Error(t, orch.submitTurn(context.Background(), &r, h.prov.sess, "do the work"))

			got, err := h.store.Run(context.Background(), r.ID)
			require.NoError(t, err)
			require.Equal(t, statusFailed, got.Status)
			require.Nil(t, got.PendingSubmit)
			require.Equal(t, 1, h.prov.sess.promptCount())

			posts := h.mc.transcriptSnapshot()
			require.Len(t, posts, 1)
			require.Equal(t, "error", posts[0].msg.Type)
			require.Equal(t, "submission unconfirmed", posts[0].msg.Content)
			require.Equal(t, r.TaskID+":submission-unconfirmed", posts[0].msg.IdempotencyKey)
			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
		})
	}
}

func TestSubmitTurn_CommitsPendingBeforeSend(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil // one prompt only: the task turn

	wantPrompt := expectedTaskPrompt(h.cfg, task)
	var seen *journal.Run
	h.prov.sess.onSend = func(text string) {
		if text != wantPrompt {
			return
		}
		if r, err := h.store.Run(context.Background(), task.RunID); err == nil {
			seen = &r
		}
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.NotNil(t, seen, "SendPrompt must observe the committed journal")
	require.Equal(t, statusSubmitting, seen.Status)
	require.NotNil(t, seen.PendingSubmit)
	require.Len(t, seen.PendingSubmit.PendingID, 26, "pending id is an encoded ULID")
	require.Equal(t, wantPrompt, seen.PendingSubmit.Text)

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Nil(t, got.PendingSubmit)
}

func TestSubmitTurn_ULIDFailureHasNoSubmissionSideEffect(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil

	orig := newPendingID
	newPendingID = func() (string, error) { return "", errors.New("entropy unavailable") }
	t.Cleanup(func() { newPendingID = orig })

	err := orch.HandleTask(context.Background(), task)
	require.ErrorContains(t, err, "generate pending id")
	require.Zero(t, h.prov.sess.promptCount())

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
}

// handleTwice runs issueTask() to completion, then resets the recorders so
// the second run's calls can be asserted alone.
func handleTwice(t *testing.T, h *harness, sub *recAX, orch *Orchestrator, mutate func(*multicaclient.Task)) multicaclient.Task {
	t.Helper()
	require.NoError(t, orch.HandleTask(context.Background(), issueTask()))
	sub.resetCalls()
	h.prov.sess.resetPrompts()
	second := issueTask()
	second.RunID = "run-2"
	second.TaskID = "task-2"
	second.PriorSessionID = "sess-1"
	if mutate != nil {
		mutate(&second)
	}
	return second
}

func TestHandleTask_SecondRunAttachesToPriorSession(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, nil)
	startBefore, attachBefore := h.prov.counts()

	require.NoError(t, orch.HandleTask(context.Background(), second))

	start, attach := h.prov.counts()
	require.Equal(t, startBefore, start, "a resumed task must not start a new provider session")
	require.Equal(t, attachBefore+1, attach)
	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.Contains(t, sub.callSnapshot(), "SuspendTask")
	require.Equal(t, []string{expectedTaskPrompt(h.cfg, second)}, h.prov.sess.promptSnapshot(),
		"a resumed task is not bootstrapped")

	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.False(t, r.BootstrapDone)
	require.Equal(t, statusDone, r.Status)
}

// A doc is a long-lived entity per (agent, doc): a later claim naming the
// journaled session resumes the same task and conversation.
func TestHandleTask_DocRunResumesPriorSession(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	require.NoError(t, orch.HandleTask(context.Background(), docTask()))
	sub.resetCalls()
	h.prov.sess.resetPrompts()
	second := docTask()
	second.RunID, second.TaskID, second.PriorSessionID = "run-doc-2", "task-doc-2", "sess-1"
	second.DocCommentContent = "and the intro"

	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.Equal(t, []string{expectedTaskPrompt(h.cfg, second)}, h.prov.sess.promptSnapshot(),
		"a resumed task is not bootstrapped")
	require.Zero(t, h.mc.hydrateCount())
	require.Empty(t, h.mc.statusSnapshot())
	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.Equal(t, taskName(docTask()), r.ActorName)
	require.Equal(t, statusDone, r.Status)
}

func TestHandleTask_SecondRunFingerprintMismatch(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, func(task *multicaclient.Task) {
		task.Repos = []multicaclient.Repo{{URL: "https://github.com/acme/other.git"}}
	})

	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.Equal(t, append(slices.Clone(recreateCalls), "SuspendTask"), sub.callSnapshot())
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")

	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)
	fp, _, _ := h.runFingerprintFor(t, orch, "default", second)
	require.Equal(t, fp, r.Fingerprint)
}

func TestHandleTask_SecondRunAttachFailureFallsBackToStart(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, nil)
	startBefore, attachBefore := h.prov.counts()
	h.prov.attachErrs = []error{fmt.Errorf("provider session expired: %w", provider.ErrSessionGone)}

	require.NoError(t, orch.HandleTask(context.Background(), second))

	start, attach := h.prov.counts()
	require.Equal(t, attachBefore+1, attach)
	require.Equal(t, startBefore+1, start)
	require.NotContains(t, sub.callSnapshot(), "CreateTask", "the task itself only needed a resume")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")

	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.True(t, r.BootstrapDone)
}

// A run that failed before its task was ready journaled nothing to inherit, so
// the next run resumes from the last ready one instead of recreating the task.
func TestHandleTask_UnreadyRunDoesNotRecreateTask(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, nil)
	failed := issueTask()
	failed.RunID, failed.TaskID = "run-failed", "task-failed"
	seedRun(t, h, failed, "", "")
	require.NoError(t, h.store.UpdateRun(context.Background(), failed.RunID, func(r *journal.Run) error {
		r.Status = statusFailed
		return nil
	}))

	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
}

// A run that recreated the task and failed before journaling leaves an empty
// workspace behind the last ready run's fingerprint; the next claim without a
// session to resume bootstraps it rather than trusting it.
func TestHandleTask_RecreatedByFailedRunIsBootstrapped(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, func(task *multicaclient.Task) { task.PriorSessionID = "" })
	require.NoError(t, sub.DeleteTask(context.Background(), h.cfg.AX.Atespace, taskName(second)))
	seedTask(t, sub, h.cfg, taskName(second))
	failed := issueTask()
	failed.RunID, failed.TaskID = "run-failed", "task-failed"
	seedRun(t, h, failed, "", "")
	sub.resetCalls()

	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)
}

// Multica decides resumption: a claim that names no session, or one this task
// does not have, gets a new conversation in the kept task; the idempotent
// bootstrap only fetches into an existing clone.
func TestHandleTask_ResumesOnlyTheClaimedSession(t *testing.T) {
	for _, prior := range []string{"", "sess-other"} {
		t.Run("prior="+prior, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			second := handleTwice(t, h, sub, orch, func(task *multicaclient.Task) { task.PriorSessionID = prior })
			startBefore, attachBefore := h.prov.counts()

			require.NoError(t, orch.HandleTask(context.Background(), second))

			start, attach := h.prov.counts()
			require.Equal(t, startBefore+1, start)
			require.Equal(t, attachBefore, attach)
			calls := sub.callSnapshot()
			require.NotContains(t, calls, "CreateTask")
			require.NotContains(t, calls, "DeleteTask")
			prompts := h.prov.sess.promptSnapshot()
			require.Len(t, prompts, 2)
			require.Contains(t, prompts[0], "git fetch")
			r, err := h.store.Run(context.Background(), second.RunID)
			require.NoError(t, err)
			require.True(t, r.BootstrapDone)
			require.Equal(t, statusDone, r.Status)
		})
	}
}

// Agents sharing an issue get their own task and session: neither attaches
// the other's session nor recreates the other's task, even with different
// profile shapes.
func TestHandleTask_AgentsOnOneIssueGetSeparateTasks(t *testing.T) {
	cfg := testConfig()
	cfg.Profiles["fast"] = config.Profile{Model: "model-b", NetworkProfile: config.NetworkProfileLocked}
	h := newHarness(t, cfg)
	h.mc.runtimes = []multicaclient.RegisteredRuntime{{ID: "rt-test", Profile: "default"}, {ID: "rt-fast", Profile: "fast"}}
	sub := newRecAX()
	orch := h.orchestrator(sub)
	a := issueTask()
	require.NoError(t, orch.HandleTask(context.Background(), a))

	b := issueTask()
	b.RunID, b.TaskID, b.AgentID, b.RuntimeID = "run-b", "task-b", "agent-2", "rt-fast"
	b.PriorSessionID = "sess-1" // agent A's session
	sub.resetCalls()
	require.NoError(t, orch.HandleTask(context.Background(), b))
	require.NotEqual(t, taskName(a), taskName(b))
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Contains(t, sub.callSnapshot(), "CreateTask")
	require.Empty(t, h.prov.attachIDs, "agent B never attaches agent A's session")

	a2 := issueTask()
	a2.RunID, a2.TaskID, a2.PriorSessionID = "run-a2", "task-a2", "sess-1"
	sub.resetCalls()
	h.prov.sess.resetPrompts()
	require.NoError(t, orch.HandleTask(context.Background(), a2))
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
	require.Equal(t, []string{expectedTaskPrompt(h.cfg, a2)}, h.prov.sess.promptSnapshot())

	for _, task := range []multicaclient.Task{a, b, a2} {
		r, err := h.store.Run(context.Background(), task.RunID)
		require.NoError(t, err)
		require.Equal(t, taskName(task), r.ActorName)
		require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
	}
}

// The run's session is pinned in Multica once journaled and reported again on
// completion, so Multica's resume pointer names it.
func TestHandleTask_ReportsSessionToMultica(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())

	require.NoError(t, orch.HandleTask(context.Background(), issueTask()))

	h.mc.mu.Lock()
	defer h.mc.mu.Unlock()
	require.Equal(t, []string{"sess-1"}, h.mc.pinned)
	require.Len(t, h.mc.completions, 1)
	require.Equal(t, "sess-1", h.mc.completions[0].task.SessionID)
}

// The claim's agent.model reaches the provider only when a profile offers it:
// the gateway authorizes by host, so any other model string would run on the
// operator's credentials.
func TestHandleTask_AgentModel(t *testing.T) {
	cases := []struct {
		name       string
		agentModel string
		wantModel  string
		wantNotice bool
	}{
		{name: "listed", agentModel: "model-b", wantModel: "model-b"},
		{name: "unlisted falls back to the profile", agentModel: "litellm/not-offered", wantModel: "model-a", wantNotice: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			orch := h.orchestrator(newRecAX())
			cfg := testConfig()
			cfg.Profiles["fast"] = config.Profile{Model: "model-b"}
			orch.ReloadConfig(cfg)
			task := issueTask()
			task.Repos = nil
			task.AgentModel = tc.agentModel

			require.NoError(t, orch.HandleTask(context.Background(), task))

			require.NotEmpty(t, h.prov.startOpts)
			require.Equal(t, tc.wantModel, h.prov.startOpts[0].Model)
			require.Equal(t, tc.wantNotice, strings.Contains(h.prov.sess.promptSnapshot()[0], "not offered by this runtime"))
		})
	}
}

// Claim features the runtime ignores are named to the agent rather than
// failing the run.
func TestHandleTask_UnsupportedFeatureNotices(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil
	task.PluginHookTools = true
	task.RemoteMCPConnections = true
	task.CustomEnv = true
	task.CustomArgs = true
	task.ServiceTier = "priority"

	require.NoError(t, orch.HandleTask(context.Background(), task))

	prompt := h.prov.sess.promptSnapshot()[0]
	for _, notice := range []string{
		"plugin hook tools are not available on this runtime",
		"remote MCP connections are not available on this runtime",
		"the agent's custom environment variables are not passed on this runtime; declare credentials as agent credentials for egress",
		"the agent's custom CLI arguments are not passed on this runtime",
		`service tier "priority" is not supported on this runtime`,
	} {
		require.Contains(t, prompt, notice)
	}
	require.Empty(t, unsupportedFeatureNotices(issueTask(), config.Profile{}))
}

func TestEnsureTask_SquadAlwaysFresh(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)

	task := multicaclient.Task{
		RunID:       "run-squad-1",
		TaskID:      "task-squad",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		RuntimeID:   "rt-test",
		Kind:        "squad",
		IssueID:     "issue-squad",
		Repos:       []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:   "mat_supersecret",
	}
	prior := task
	prior.RunID = "run-squad-0"
	fp, _, _ := h.runFingerprintFor(t, orch, "default", prior)
	seedRun(t, h, prior, fp, "sess-squad-old")
	seedTask(t, sub, h.cfg, taskName(prior))

	// Call 1 drains the bootstrap clone; call 2 is the leader turn.
	h.prov.sess.eventScripts = [][]provider.Event{
		{turnEnd("6")},
		{msg("7", "OUTCOME: no_action"), msg("8", "REASON: nothing to do"), turnEndText("9", "OUTCOME: no_action\nREASON: nothing to do")},
	}
	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, append(slices.Clone(recreateCalls), "SuspendTask"), sub.callSnapshot(),
		"squad tasks are recreated even with a matching fingerprint")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)
	require.Equal(t, "sess-1", r.ProviderSessionID)
}

func TestTaskNameFor(t *testing.T) {
	cases := []struct {
		name string
		task multicaclient.Task
		want string
	}{
		{"issue id", multicaclient.Task{Kind: "issue", AgentID: "agent-9", IssueID: "issue-9", TaskID: "task-9"}, "multica-rt-issue-agent-9-issue-9"},
		{"issue fallback", multicaclient.Task{Kind: "issue", AgentID: "agent-9", TaskID: "task-9"}, "multica-rt-issue-agent-9-task-9"},
		{"chat session", multicaclient.Task{Kind: "chat", ChatSessionID: "chat-9", TaskID: "task-9"}, "multica-rt-chat-chat-9"},
		{"chat fallback", multicaclient.Task{Kind: "chat", TaskID: "task-9"}, "multica-rt-chat-task-9"},
		{"squad", multicaclient.Task{Kind: "squad", TaskID: "task-9"}, "multica-rt-squad-task-9"},
		// One task per quick-create run, even when a parent issue is set.
		{"quick-create", multicaclient.Task{Kind: "quick-create", TaskID: "task-9", ParentIssueID: "issue-9"}, "multica-rt-quick-create-task-9"},
		{"autopilot", multicaclient.Task{Kind: "autopilot", AgentID: "agent-9", TaskID: "task-9", AutopilotRunID: "ar-9"}, "multica-rt-autopilot-task-9"},
		{"doc", multicaclient.Task{Kind: "doc", AgentID: "agent-9", TaskID: "task-9", DocID: "doc-9"}, "multica-rt-doc-agent-9-doc-9"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := taskNameFor("rt", tc.task)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// An over-long entity ID is shortened deterministically, and distinct IDs
// never collapse onto one name.
func TestTaskNameFor_NameLengthLimitIsDeterministic(t *testing.T) {
	name := func(issueID string) string {
		got, _, err := taskNameFor("rt", multicaclient.Task{Kind: "issue", AgentID: "agent-9", IssueID: issueID, TaskID: "task-9"})
		require.NoError(t, err)
		return got
	}
	long := strings.Repeat("a", 60)
	first := name(long)
	require.Equal(t, first, name(long))
	require.LessOrEqual(t, len(first), 63)
	require.True(t, strings.HasPrefix(first, "multica-rt-issue-agent-9-aaa"), first)
	require.NotEqual(t, first, name(strings.Repeat("b", 60)))
}

// Real UUIDs always overflow the label limit; the hashed name still tells
// agents and issues apart, and the AX session ID stays the issue.
func TestTaskNameFor_IssueTaskPerAgent(t *testing.T) {
	const issueID = "0b7c3d4e-1111-4222-8333-944455556666"
	name := func(agentID string) (string, string) {
		got, entityID, err := taskNameFor(ax.RuntimeKey("ws", "bridge"), multicaclient.Task{Kind: "issue", AgentID: agentID, IssueID: issueID})
		require.NoError(t, err)
		require.NoError(t, ax.ValidateTaskName(got))
		return got, entityID
	}
	a, entityID := name("1a2b3c4d-aaaa-4bbb-8ccc-0123456789ab")
	b, _ := name("1a2b3c4d-aaaa-4bbb-8ccc-0123456789ac")
	again, _ := name("1a2b3c4d-aaaa-4bbb-8ccc-0123456789ab")
	require.Equal(t, a, again)
	require.NotEqual(t, a, b, "agents differing past the truncation point get distinct tasks")
	require.Equal(t, issueID, entityID)

	_, _, err := taskNameFor("rt", multicaclient.Task{Kind: "issue", IssueID: "issue-9"})
	require.Error(t, err, "an issue claim without an agent has no task")
}

// A doc task is shared by every run of one agent on one doc, an autopilot task
// is distinct per run.
func TestTaskNameFor_DocPerAgentAutopilotPerRun(t *testing.T) {
	name := func(task multicaclient.Task) string {
		got, _, err := taskNameFor(ax.RuntimeKey("ws", "bridge"), task)
		require.NoError(t, err)
		require.NoError(t, ax.ValidateTaskName(got))
		return got
	}
	const doc = "0b7c3d4e-1111-4222-8333-944455556666"
	docRun := func(agentID, taskID string) multicaclient.Task {
		return multicaclient.Task{Kind: "doc", AgentID: agentID, RuntimeID: "rt-test", TaskID: taskID, DocID: doc}
	}
	agentA, agentB := "1a2b3c4d-aaaa-4bbb-8ccc-0123456789ab", "1a2b3c4d-aaaa-4bbb-8ccc-0123456789ac"
	require.Equal(t, name(docRun(agentA, "task-1")), name(docRun(agentA, "task-2")))
	require.NotEqual(t, name(docRun(agentA, "task-1")), name(docRun(agentB, "task-1")))
	_, entityID, err := taskNameFor("rt", docRun(agentA, "task-1"))
	require.NoError(t, err)
	require.Equal(t, doc, entityID)

	autopilotRun := func(taskID string) multicaclient.Task {
		return multicaclient.Task{Kind: "autopilot", AgentID: agentA, RuntimeID: "rt-test", TaskID: taskID, AutopilotRunID: "ar-1"}
	}
	require.Equal(t, name(autopilotRun("task-1")), name(autopilotRun("task-1")))
	require.NotEqual(t, name(autopilotRun("task-1")), name(autopilotRun("task-2")))
}

// Bad server data fails the claim before any AX call or journal write.
func TestHandleTask_InvalidClaimFailsFast(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*multicaclient.Task)
		wantErr string
	}{
		{"issue id with slash", func(task *multicaclient.Task) { task.IssueID = "issue/1" }, "invalid task name"},
		{"issue id with spaces", func(task *multicaclient.Task) { task.IssueID = "has spaces" }, "invalid task name"},
		{"issue id with trailing dash", func(task *multicaclient.Task) { task.IssueID = "trailing-" }, "invalid task name"},
		{"ssh repo", func(task *multicaclient.Task) {
			task.Repos = []multicaclient.Repo{{URL: "git@github.com:acme/repo.git"}}
		}, "not a valid https URL"},
		{"http repo", func(task *multicaclient.Task) {
			task.Repos = []multicaclient.Repo{{URL: "http://github.com/acme/repo.git"}}
		}, "not a valid https URL"},
		{"no usable repo", func(task *multicaclient.Task) {
			task.Repos = []multicaclient.Repo{{URL: "http://github.com/acme/repo.git", Name: "repo"}, {URL: "https://github.com/..", Name: ""}}
		}, "not a valid https URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			task := issueTask()
			tc.mutate(&task)

			require.ErrorContains(t, orch.HandleTask(context.Background(), task), tc.wantErr)
			require.Empty(t, sub.callSnapshot())
			require.Zero(t, h.prov.sess.promptCount())
			_, err := h.store.Run(context.Background(), task.RunID)
			require.Error(t, err, "an invalid claim must not be journaled")
		})
	}
}

// A multi-repo claim runs with its usable repositories and names each
// skipped one in a notice.
func TestHandleTask_SkipsUnusableRepos(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = []multicaclient.Repo{
		{URL: "https://github.com/acme/repo.git", Name: "repo"},
		{URL: "http://github.com/acme/plain.git", Name: "plain"},
		{URL: "https://github.com/..", Name: ""},
		{URL: "https://github.com/acme/web", Name: "web"},
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	prompt := strings.Join(h.prov.sess.promptSnapshot(), "\n")
	for _, want := range []string{
		`a repository was skipped: repository URL "http://github.com/acme/plain.git" is not a valid https URL`,
		`repository "https://github.com/.." was skipped: its URL has no usable directory name`,
		"checked out in ./repo",
		"checked out in ./web",
	} {
		require.Contains(t, prompt, want)
	}
	require.NotContains(t, prompt, "Repository: http://github.com/acme/plain.git")
}

func TestValidateRepoURL(t *testing.T) {
	for _, ok := range []string{
		"", // repo-less tasks never clone
		"https://github.com/acme/repo.git",
		"https://example.com/acme/repo",
	} {
		require.NoError(t, validateRepoURL(ok), ok)
	}
	for _, bad := range []string{
		"git@github.com:acme/repo.git",
		"ssh://git@github.com/acme/repo.git",
		"http://github.com/acme/repo.git",
		"github.com/acme/repo.git",
		"not a url",
		"https://user:secret@github.com/acme/repo.git",
		"https://secret@github.com/acme/repo.git",
		"http://secret@github.com/acme/repo.git",
	} {
		err := validateRepoURL(bad)
		require.Error(t, err, bad)
		require.NotContains(t, err.Error(), "secret", bad)
	}
}

func TestBootstrap_IdempotentAndMarked(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], bootstrapScript(task.Repos))
	require.Empty(t, h.mc.transcriptSnapshot(), "the clone turn is drained silently")
	require.Equal(t, 2, h.prov.sess.eventCalls, "one bootstrap drain plus one task turn")
	require.Empty(t, h.prov.sess.sinceIDs[0], "the bootstrap drain starts at the session baseline")
}

// A single repository without ref renders the script that predates
// multi-repo support byte for byte, and keeps its fingerprint field.
func TestBootstrapScriptLayouts(t *testing.T) {
	api := multicaclient.Repo{URL: "https://github.com/acme/api.git", Name: "api"}
	web := multicaclient.Repo{URL: "https://github.com/acme/web", Ref: "release/1.x", Name: "web"}

	require.Equal(t, `if [ ! -d .git ]; then rm -rf .clone.* && d=$(mktemp -d "$PWD/.clone.XXXXXX")`+
		` && git clone -q --no-checkout 'https://github.com/acme/api.git' "$d" && mkdir -p "$d/.git/info"`+
		` && printf '%s\n' '/.multica-skills-*/' '/.clone.*/' >> "$d/.git/info/exclude"`+
		` && git --git-dir="$d/.git" --work-tree=. reset -q --hard && mv "$d/.git" . && rm -rf "$d"`+
		"; else git fetch -q origin; fi\n",
		bootstrapScript([]multicaclient.Repo{api}))
	require.Equal(t, []byte(api.URL), reposKey([]multicaclient.Repo{api}))

	withRef := bootstrapScript([]multicaclient.Repo{web})
	require.Contains(t, withRef, "git clone -q --no-checkout --branch 'release/1.x' 'https://github.com/acme/web' ")
	require.NotContains(t, withRef, "mkdir -p './web'")

	multi := bootstrapScript([]multicaclient.Repo{api, web})
	lines := strings.Split(strings.TrimSuffix(multi, "\n"), "\n")
	require.Len(t, lines, 3)
	require.Equal(t, "set -e", lines[0], "one failed clone fails the bootstrap")
	require.True(t, strings.HasPrefix(lines[1], "(mkdir -p './api' && cd './api' && if [ ! -d .git ]"), lines[1])
	require.True(t, strings.HasPrefix(lines[2], "(mkdir -p './web' && cd './web' && if [ ! -d .git ]"), lines[2])
	dash := bootstrapScript([]multicaclient.Repo{api, {URL: "https://github.com/acme/x", Name: "-x"}})
	require.Contains(t, dash, "(mkdir -p './-x' && cd './-x' && ", "a leading dash is not an option")
	require.NotContains(t, multi, skillsDirPrefix, "skills sit outside subdirectory clones")

	keys := map[string]bool{}
	for _, repos := range [][]multicaclient.Repo{nil, {api}, {web}, {api, web}, {web, api}} {
		keys[string(reposKey(repos))] = true
	}
	require.Len(t, keys, 5, "every repository layout has its own fingerprint")
}

// Several repositories are cloned side by side, each at its ref, and a rerun
// only fetches.
func TestBootstrapScriptMultiRepo(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
		return string(out)
	}
	var repos []multicaclient.Repo
	for _, name := range []string{"api", "web"} {
		origin := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.Mkdir(origin, 0o700))
		git(origin, "init", "-q")
		require.NoError(t, os.WriteFile(filepath.Join(origin, name), nil, 0o600))
		git(origin, "add", name)
		git(origin, "commit", "-qm", "init")
		repos = append(repos, multicaclient.Repo{URL: origin, Name: name})
	}
	git(repos[1].URL, "checkout", "-qb", "feature")
	require.NoError(t, os.WriteFile(filepath.Join(repos[1].URL, "feature"), nil, 0o600))
	git(repos[1].URL, "add", "feature")
	git(repos[1].URL, "commit", "-qm", "feature")
	repos[1].Ref = "feature"

	ws := t.TempDir()
	for range 2 {
		cmd := exec.Command("sh", "-ec", bootstrapScript(repos))
		cmd.Dir = ws
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	require.FileExists(t, filepath.Join(ws, "api", "api"))
	require.FileExists(t, filepath.Join(ws, "web", "feature"))
	require.NoDirExists(t, filepath.Join(ws, ".git"))
	require.Empty(t, git(filepath.Join(ws, "web"), "status", "--porcelain"))
}

// The bootstrap clone succeeds in a workspace that already holds operator
// files, excludes them from git, recovers from an attempt that died, and
// reruns as a fetch. The origin's path holds shell metacharacters, which the
// script must pass to git verbatim.
func TestBootstrapScriptNonEmptyWorkspace(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
		return string(out)
	}
	origin := filepath.Join(t.TempDir(), "o$HOME;`false`'q")
	require.NoError(t, os.Mkdir(origin, 0o700))
	git(origin, "init", "-q")
	require.NoError(t, os.WriteFile(filepath.Join(origin, "README"), []byte("hi"), 0o600))
	git(origin, "add", "README")
	git(origin, "commit", "-qm", "init")

	ws := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(ws, skillsDirPrefix+"a", "s"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(ws, skillsDirPrefix+"a", "s", "SKILL.md"), nil, 0o600))

	run := func(path string) error {
		cmd := exec.Command("sh", "-ec", bootstrapScript([]multicaclient.Repo{{URL: origin}}))
		cmd.Dir = ws
		cmd.Env = append(os.Environ(), "PATH="+path)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%w: %s", err, out)
		}
		return nil
	}

	// An attempt that dies after the clone leaves no .git behind.
	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"),
		[]byte("#!/bin/sh\ncase \"$*\" in *reset*) exit 1;; esac\nexec "+realGit+" \"$@\"\n"), 0o700))
	require.Error(t, run(bin+string(os.PathListSeparator)+os.Getenv("PATH")))
	require.NoDirExists(t, filepath.Join(ws, ".git"))

	for range 2 {
		require.NoError(t, run(os.Getenv("PATH")))
	}
	require.FileExists(t, filepath.Join(ws, "README"))
	require.Empty(t, git(ws, "status", "--porcelain"), "operator files are excluded")
	exclude, err := os.ReadFile(filepath.Join(ws, ".git", "info", "exclude"))
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(string(exclude), "/.clone.*/"), "a retry does not duplicate excludes")
	leftovers, err := filepath.Glob(filepath.Join(ws, ".clone.*"))
	require.NoError(t, err)
	require.Empty(t, leftovers)
}

func TestMarkFailed_DoesNotClobberTerminalStatuses(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	ctx := context.Background()

	for st, want := range map[journal.RunStatus]journal.RunStatus{
		statusFailed:    statusFailed,
		statusDone:      statusDone,
		statusCancelled: statusCancelled,
		statusStreaming: statusFailed,
	} {
		id := "run-" + string(st)
		require.NoError(t, h.store.CreateRun(ctx, journal.Run{
			ID: id, TaskID: id, Kind: "issue", Profile: "default",
			Payload: json.RawMessage(`{}`), Deadline: time.Now().Add(time.Hour), Status: st,
		}))
		orch.markFailed(ctx, id)
		got, err := h.store.Run(ctx, id)
		require.NoError(t, err)
		require.Equal(t, want, got.Status, st)
	}
}

// failOnDoneStore fails every UpdateRun that would mark a run done.
type failOnDoneStore struct {
	journal.Store
}

func (s *failOnDoneStore) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	return s.Store.UpdateRun(ctx, id, func(r *journal.Run) error {
		if err := fn(r); err != nil {
			return err
		}
		if r.Status == statusDone {
			return errors.New("journal: simulated done-mark failure")
		}
		return nil
	})
}

// stateSettleAX calls onRead after every GetTask.
type stateSettleAX struct {
	ax.Client
	onRead func(n int64)
	reads  atomic.Int64
}

func (s *stateSettleAX) GetTask(ctx context.Context, atespace, name string) (*v1.Task, error) {
	n := s.reads.Add(1)
	t, err := s.Client.GetTask(ctx, atespace, name)
	s.onRead(n)
	return t, err
}

// A turn landing in finalize's asynchronous suspend window waits for the task
// to settle and proceeds.
func TestHandleTask_TransitionalTaskStateSettles(t *testing.T) {
	h := newHarness(t, testConfig())
	fakeAX := axtest.New()
	name := taskName(chatTask())
	seedTask(t, fakeAX, h.cfg, name)
	fakeAX.SetSuspendingNext(1)
	_, _ = fakeAX.SuspendTask(context.Background(), h.cfg.AX.Atespace, name)
	base := &stateSettleAX{Client: fakeAX, onRead: func(n int64) {
		if n == 1 {
			_, _ = fakeAX.SuspendTask(context.Background(), h.cfg.AX.Atespace, name)
		}
	}}

	orch := h.orchestrator(base)
	orch.taskSettleInterval = time.Millisecond
	require.NoError(t, orch.HandleTask(context.Background(), chatTask()))
	require.GreaterOrEqual(t, base.reads.Load(), int64(2), "the task must be re-read after waiting to settle")
	require.NotEmpty(t, h.mc.completionSnapshot())
}

// Reconciliation ignores terminal runs, so a failed run must suspend its task
// itself or the task keeps running until the TTL reaper.
func TestHandleTask_FailureAfterTaskExistsSuspendsIt(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()
	h.creds.err = errors.New("injected EnsureSecret failure")

	require.ErrorContains(t, orch.HandleTask(context.Background(), task), "injected EnsureSecret failure")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))
}

// A setup placeholder git Secret means "no usable credential": the claim
// proceeds and the host keeps a pass-through rule so public clones work.
func TestDeriveGatewayRules_PlaceholderGitSecretIsPassThrough(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", kube.GitCredentialRef("creds", "default", "github.com").Secret, "token", kube.PlaceholderSecretValue))

	rules, err := orch.deriveGatewayRules(context.Background(), taskName(task), "default", h.cfg.Profiles["default"], config.Binding{}, task.AgentID)
	require.NoError(t, err)
	require.Len(t, rules, 3)
	for _, rule := range rules {
		if rule.GetHttps().GetHostnames()[0] == "github.com" {
			require.Empty(t, rule.GetHttps().GetEffects().GetReplaceHeaders())
		}
	}
}

// An empty derivation must fail the claim rather than run the task deny-all.
func TestDeriveGatewayRules_EmptyRuleSetFailsClaim(t *testing.T) {
	cfg := testConfig()
	cfg.Multica.ServerURL = ""
	o := New(Deps{Cfg: cfg, AX: newRecAX(), Credentials: &fakeCredentials{}})

	_, err := o.deriveGatewayRules(context.Background(), "multica-chat-chat-1", "default", cfg.Profiles["default"], config.Binding{}, "agent-1")
	require.ErrorContains(t, err, "derive gateway rules")
}

// A credential-store read failure must never be mistaken for "no credential",
// which would silently downgrade the host to a pass-through rule.
func TestDeriveGatewayRules_CredentialStoreFailureFailsClaim(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	boom := errors.New("kubernetes unavailable")
	h.creds.getErr = boom

	_, err := orch.deriveGatewayRules(context.Background(), "multica-issue-issue-1", "default", h.cfg.Profiles["default"], config.Binding{}, "agent-1")
	require.ErrorIs(t, err, boom)
}

// Once CompleteTask succeeded the remote outcome is authoritative: a failing
// done mark must never turn into a FailTask.
func TestClaimLoop_CompletedTaskIsNeverFailedAfterDoneMarkFails(t *testing.T) {
	h := newHarness(t, testConfig())
	h.mc.claimQueue = []multicaclient.Task{chatTask()}
	orch := New(Deps{
		Store:       &failOnDoneStore{Store: h.store},
		Multica:     h.mc,
		AX:          newRecAX(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})

	require.NoError(t, orch.ClaimLoop(context.Background()))
	require.NotEmpty(t, h.mc.completionSnapshot())
	require.Empty(t, h.mc.failedSnapshot())
}

// The run deadline and the failure expire together, so the teardown (journal
// mark, suspend, FailTask) must run on a detached context.
func TestClaimLoop_RunDeadlineExpiryStillTearsDown(t *testing.T) {
	h := newHarness(t, testConfig())
	h.cfg.AX.RunDeadline = 250 * time.Millisecond
	stalled := make(chan provider.Event)
	defer close(stalled)
	h.prov = &fakeProvider{sess: &fakeSession{id: "sess-1", eventsCh: stalled}}
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()
	h.mc.claimQueue = []multicaclient.Task{task}

	require.NoError(t, orch.ClaimLoop(context.Background()))

	require.Eventually(t, func() bool {
		r, err := h.store.Run(context.Background(), task.RunID)
		return err == nil && r.Status == statusFailed
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, sub.suspendCtxErr(0), "SuspendTask must run on a live context")
	require.NoError(t, h.mc.failCtxErr(0), "FailTask must run on a live context")
	require.Len(t, h.mc.failedSnapshot(), 1)
	require.Equal(t, "sess-1", h.mc.failedSnapshot()[0].SessionID, "the failure reports the journaled session")
	require.Eventually(t, func() bool {
		st, err := sub.GetTask(context.Background(), h.cfg.AX.Atespace, taskName(task))
		return err == nil && st.GetStatus().GetState() == v1.TaskState_TASK_STATE_SUSPENDED
	}, 5*time.Second, 10*time.Millisecond)
	require.True(t, h.prov.sess.isClosed())
}

// A task that exists in AX without a journaled run (a crash between CreateTask
// and the journal write, or a wiped journal) has an unknown workspace, so it is
// recreated and bootstrapped rather than resumed.
func TestHandleTask_UnjournaledExistingTaskIsRecreated(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedTask(t, sub, h.cfg, taskName(task))

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, append(slices.Clone(recreateCalls), "SuspendTask"), sub.callSnapshot())
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
}

// A resumed task whose journal names no provider session gets a new session
// and counts as fresh: the workspace's provenance is unknown.
func TestEnsureTask_NoJournaledSessionIsFresh(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task, r := existingTask(t, h, sub, orch, true, "")

	_, fresh, err := orch.ensureForTest(context.Background(), t, &r, task)
	require.NoError(t, err)
	require.True(t, fresh)
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	start, attach := h.prov.counts()
	require.Equal(t, 1, start)
	require.Zero(t, attach)
}

// A failure between the task resume and the session attach still suspends the
// task; otherwise it would run until the TTL sweep.
func TestHandleTask_AttachFailureSuspendsResumedTask(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.attachAttempts = 1
	task := issueTask()
	fp, _, _ := h.runFingerprintFor(t, orch, "default", task)
	priorTask := task
	priorTask.RunID, priorTask.TaskID = "run-prior", "task-prior"
	seedRun(t, h, priorTask, fp, "sess-1")
	seedTask(t, sub, h.cfg, taskName(task))
	task.PriorSessionID = "sess-1"
	h.prov.attachErr = errors.New("router unreachable")

	require.ErrorContains(t, orch.HandleTask(context.Background(), task), "router unreachable")

	calls := sub.callSnapshot()
	require.Contains(t, calls, "ResumeTask")
	require.Contains(t, calls, "SuspendTask")
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))
	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
}

// The failure mark is often written after the run deadline expired, so it must
// not depend on the run context.
func TestMarkFailed_SurvivesExpiredContext(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID: "run-x", TaskID: "run-x", Kind: "issue", Profile: "default",
		Payload: json.RawMessage(`{}`), Deadline: time.Now().Add(time.Hour), Status: statusStreaming,
	}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	orch.markFailed(ctx, "run-x")

	got, err := h.store.Run(context.Background(), "run-x")
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
}

// A claim's model is honoured only when a profile with the same harness offers
// it; a non-OpenCode task also bakes in one model host.
func TestModelOffered_RequiresCompatibleProfile(t *testing.T) {
	live := testConfig()
	live.Profiles["claude"] = config.Profile{Harness: config.HarnessClaudeCode, Model: "anthropic/claude-x", ModelProvider: "anthropic"}
	live.Profiles["claude-gw"] = config.Profile{Harness: config.HarnessClaudeCode, Model: "anthropic/claude-y", ModelProvider: "gw.example.com"}
	live.Profiles["oc-gw"] = config.Profile{Model: "openai/gpt-x", ModelProvider: "gw.example.com"}

	opencode, claude := live.Profiles["default"], live.Profiles["claude"]
	require.True(t, modelOffered(live, opencode, "model-a"))
	require.True(t, modelOffered(live, opencode, "openai/gpt-x"), "an OpenCode task carries every OpenCode gateway")
	require.False(t, modelOffered(live, opencode, "anthropic/claude-x"), "another harness")
	require.True(t, modelOffered(live, claude, "anthropic/claude-x"))
	require.False(t, modelOffered(live, claude, "anthropic/claude-y"), "another model host")
	require.False(t, modelOffered(live, claude, "model-a"), "another harness")
}
