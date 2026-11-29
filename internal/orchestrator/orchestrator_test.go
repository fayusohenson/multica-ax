package orchestrator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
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

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/ax/axtest"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	v1 "github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// recAX records ax.Client calls in order and injects per-method failures via
// failOn.
type recAX struct {
	ax.Client
	mu             sync.Mutex
	calls          []string
	failOn         map[string]error
	created        []createdTask
	gateways       []gatewayWrite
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
	mu        sync.Mutex
	id        string
	prompts   []string
	promptIDs []string
	sendErrs  []error // indexed by call; beyond the slice, sends succeed
	// turn is the session's latest turn; a successful send replaces it. end,
	// when set, is reported as the turn's terminal event.
	turn     *agentapi.Turn
	end      *agentapi.Event
	infoErr  error
	closed   bool
	aborts   int
	abortErr error
	onSend   func(text string)

	// events is served by Events when no per-call script applies. With no
	// script at all, Events delivers one turn_end so runs reach finalization.
	events []agentapi.Event
	// eventScripts[n] scripts the (n+1)th Events call.
	eventScripts [][]agentapi.Event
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
	eventsCh    chan agentapi.Event
	extraCh     []<-chan agentapi.Event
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
	configs      []agentapi.RunConfig
	configureErr error
	// skills holds the written skill files by "name/path"; ClearSkills
	// empties it. writeErr fails skill writes too.
	skills      map[string][]byte
	skillClears int
	// workspaces records every PrepareWorkspace call; workspace is its
	// outcome (ready when nil) and workspaceErr its error. workspaceHang
	// keeps the preparation running until Abort. prepared is the outcome
	// the session reports, kept across handles.
	workspaces    [][]agentapi.Repo
	workspace     *agentapi.Workspace
	workspaceErr  error
	workspaceHang bool
	preparing     bool
	prepDone      chan struct{}
	prepared      *agentapi.Workspace
	waitCalls     int
	// preparedUnwaited makes the next WaitIdle return at once after a
	// preparation ended.
	preparedUnwaited bool
}

func (s *fakeSession) SessionID() string { return s.id }

func (s *fakeSession) Workdir() string { return "/workspace" }

func (s *fakeSession) PrepareWorkspace(_ context.Context, repos []agentapi.Repo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return agentclient.ErrSessionClosed
	}
	s.workspaces = append(s.workspaces, slices.Clone(repos))
	if s.workspaceErr != nil {
		return s.workspaceErr
	}
	s.preparing, s.prepDone = true, make(chan struct{})
	s.prepared = &agentapi.Workspace{State: agentapi.WorkspacePreparing}
	if !s.workspaceHang {
		s.finishPreparing()
	}
	return nil
}

// finishPreparing records the scripted outcome. s.mu must be held.
func (s *fakeSession) finishPreparing() {
	s.preparing, s.preparedUnwaited = false, true
	close(s.prepDone)
	ws := agentapi.Workspace{State: agentapi.WorkspaceReady}
	if s.workspace != nil {
		ws = *s.workspace
	}
	s.prepared = &ws
}

func (s *fakeSession) Opened() agentapi.Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.infoLocked()
}

func (s *fakeSession) workspaceSnapshot() [][]agentapi.Repo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.workspaces)
}

func (s *fakeSession) ClearSkills(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return agentclient.ErrSessionClosed
	}
	s.skillClears++
	clear(s.skills)
	return nil
}

func (s *fakeSession) WriteSkillFile(_ context.Context, name, path string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return agentclient.ErrSessionClosed
	}
	if s.writeErr != nil {
		return s.writeErr
	}
	if s.skills == nil {
		s.skills = map[string][]byte{}
	}
	s.skills[name+"/"+path] = slices.Clone(data)
	return nil
}

func (s *fakeSession) skillFile(path string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.skills[path]
	return data, ok
}

func (s *fakeSession) SendPrompt(_ context.Context, id, text string) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return agentclient.ErrSessionClosed
	}
	s.prompts = append(s.prompts, text)
	s.promptIDs = append(s.promptIDs, id)
	n := len(s.prompts)
	var sendErr error
	if n-1 < len(s.sendErrs) {
		sendErr = s.sendErrs[n-1]
	}
	if sendErr == nil {
		s.turn = &agentapi.Turn{PromptID: id, Running: true}
	}
	hook := s.onSend
	trace, traceName := s.trace, s.traceName
	s.mu.Unlock()

	if trace != nil {
		trace.add("prompt:" + traceName)
	}
	if hook != nil {
		hook(text)
	}
	return sendErr
}

func (s *fakeSession) Events(ctx context.Context, sinceID string) (<-chan agentapi.Event, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, agentclient.ErrSessionClosed
	}
	s.lastSince = sinceID
	s.eventCalls++
	s.sinceIDs = append(s.sinceIDs, sinceID)
	call := s.eventCalls
	if call <= len(s.eventsErrs) && s.eventsErrs[call-1] != nil {
		s.mu.Unlock()
		return nil, s.eventsErrs[call-1]
	}
	var evs []agentapi.Event
	switch {
	case call <= len(s.eventScripts):
		evs = append([]agentapi.Event(nil), s.eventScripts[call-1]...)
	case s.events != nil:
		evs = append([]agentapi.Event(nil), s.events...)
	}
	if s.eventsCh != nil && call > len(s.eventScripts) {
		// eventsCh serves the first such call; each later call gets the next
		// extraCh entry (scripting a re-opened stream) until exhausted.
		var ch <-chan agentapi.Event = s.eventsCh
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
		evs = []agentapi.Event{{ID: strconv.FormatInt(s.defaultSeq, 10), Kind: agentapi.EventTurnEnd}}
	}
	gate := s.eventsGate
	trace, traceName := s.trace, s.traceName
	s.mu.Unlock()

	ch := make(chan agentapi.Event)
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
			if trace != nil && ev.Kind == agentapi.EventTurnEnd {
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
		return "", agentclient.ErrSessionClosed
	}
	s.latestCalls++
	if s.latestErr != nil {
		return "", s.latestErr
	}
	return s.latestID, nil
}

func (s *fakeSession) Info(_ context.Context) (agentapi.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return agentapi.Session{}, agentclient.ErrSessionClosed
	}
	if s.infoErr != nil {
		return agentapi.Session{}, s.infoErr
	}
	return s.infoLocked(), nil
}

func (s *fakeSession) infoLocked() agentapi.Session {
	info := agentapi.Session{ID: s.id, Busy: s.preparing}
	if s.prepared != nil {
		ws := *s.prepared
		info.Workspace = &ws
	}
	if s.turn != nil {
		turn := *s.turn
		info.Turn = &turn
	}
	if s.end != nil {
		if info.Turn == nil {
			info.Turn = &agentapi.Turn{}
		}
		end := *s.end
		info.Turn.Running, info.Turn.End = false, &end
	}
	return info
}

func (s *fakeSession) Abort(_ context.Context) error {
	s.mu.Lock()
	s.aborts++
	if s.preparing {
		s.preparing, s.preparedUnwaited = false, true
		close(s.prepDone)
		s.prepared = &agentapi.Workspace{State: agentapi.WorkspaceFailed, Error: "the workspace preparation was aborted"}
	}
	closed := s.closed
	err := s.abortErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if closed {
		return agentclient.ErrSessionClosed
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
		return nil, agentclient.ErrSessionClosed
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
		return nil, fmt.Errorf("fakeSession: no scripted file content for %q: %w", path, agentclient.ErrFileUnavailable)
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
		return agentclient.ErrSessionClosed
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

func (s *fakeSession) Configure(_ context.Context, cfg agentapi.RunConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return agentclient.ErrSessionClosed
	}
	if s.configureErr != nil {
		return s.configureErr
	}
	s.configs = append(s.configs, cfg)
	return nil
}

// lastConfig is the RunConfig of the most recent Configure call.
func (s *fakeSession) lastConfig(t *testing.T) agentapi.RunConfig {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.NotEmpty(t, s.configs, "Configure must be called")
	return s.configs[len(s.configs)-1]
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
	preparing, prepDone, prepared := s.preparing, s.prepDone, s.preparedUnwaited
	s.preparedUnwaited = false
	s.waitCalls++
	s.mu.Unlock()
	if closed {
		return agentclient.ErrSessionClosed
	}
	if preparing {
		select {
		case <-prepDone:
			s.mu.Lock()
			s.preparedUnwaited = false
			s.mu.Unlock()
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if waitIdle || prepared {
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

func (s *fakeSession) promptIDSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.promptIDs)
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
	s.promptIDs = nil
}

type fakeAgent struct {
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
	startOpts  []agentapi.CreateSessionRequest
	attachIDs  []string
}

// liveSession replaces a closed session with a fresh handle that keeps the
// same session ID.
func (p *fakeAgent) liveSession() *fakeSession {
	if p.sess == nil {
		p.sess = &fakeSession{id: "sess-1"}
	}
	if p.sess.isClosed() {
		id := p.sess.id
		if id == "" {
			id = "sess-1"
		}
		p.sess.mu.Lock()
		prepared := p.sess.prepared
		p.sess.mu.Unlock()
		p.sess = &fakeSession{id: id, prepared: prepared}
	}
	return p.sess
}

func (p *fakeAgent) Start(_ context.Context, opts agentapi.CreateSessionRequest) (Session, error) {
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

func (p *fakeAgent) Attach(_ context.Context, sessionID string) (Session, error) {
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

func (s *fakeSession) configSnapshot() []agentapi.RunConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.configs)
}

func (p *fakeAgent) counts() (start, attach int) {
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

	failed      []multicaclient.Task
	pinned      []string
	canceled    []multicaclient.Task
	claimQueue  []multicaclient.Task
	claimCh     chan struct{}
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

func (f *fakeMultica) Heartbeat(_ context.Context) []multicaclient.RuntimeHeartbeat {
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
	return beats
}

func (f *fakeMultica) Runtimes() []multicaclient.RegisteredRuntime {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runtimeList()
}

func (f *fakeMultica) runtimeList() []multicaclient.RegisteredRuntime {
	if f.runtimes == nil {
		return []multicaclient.RegisteredRuntime{{ID: "rt-test", Profile: "default", Harness: agentapi.HarnessOpenCode, Provider: "opencode"}}
	}
	return slices.Clone(f.runtimes)
}

func (f *fakeMultica) ReportModelList(_ context.Context, runtimeID, requestID string, models []multicaclient.ModelEntry, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modelReports = append(f.modelReports, modelReport{runtimeID: runtimeID, requestID: requestID, models: models, errMsg: errMsg})
	return nil
}

type usageReport struct {
	task    multicaclient.Task
	entries []multicaclient.UsageEntry
}

func (f *fakeMultica) ReportUsage(_ context.Context, task multicaclient.Task, usage []multicaclient.UsageEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usageReports = append(f.usageReports, usageReport{task: task, entries: usage})
	return f.usageErr
}

type modelReport struct {
	runtimeID string
	requestID string
	models    []multicaclient.ModelEntry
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

// ClaimLoop mirrors the real loop: each queued task takes a slot, is prepared,
// and runs in its own goroutine; the loop returns once they all finish.
func (f *fakeMultica) ClaimLoop(ctx context.Context, hooks multicaclient.ClaimHooks) error {
	f.mu.Lock()
	tasks := append([]multicaclient.Task(nil), f.claimQueue...)
	f.mu.Unlock()
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		release := func() {}
		if hooks.Acquire != nil {
			var err error
			if release, err = hooks.Acquire(ctx); err != nil {
				return err
			}
		}
		if f.claimCh != nil {
			f.claimCh <- struct{}{}
		}
		if hooks.Prepare != nil {
			hooks.Prepare(ctx, &task)
		}
		wg.Go(func() { hooks.Handle(ctx, task, release) })
	}
	return nil
}

type harness struct {
	store *journal.SQLStore
	prov  *fakeAgent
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
	getErr      error
	annotations map[string]map[string]string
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

func (f *fakeCredentials) GetSecretWithAnnotations(ctx context.Context, ns, name, key string) (string, map[string]string, error) {
	v, err := f.GetSecret(ctx, ns, name, key)
	f.mu.Lock()
	defer f.mu.Unlock()
	return v, f.annotations[name], err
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

// requireTaskTurn asserts p is a task-turn prompt naming want, with no
// runtime notices.
func requireTaskTurn(t *testing.T, p, want string) {
	t.Helper()
	require.NotContains(t, p, "Multica runtime notices")
	require.Contains(t, p, want)
}

func testConfig() config.Config {
	cfg := config.Config{
		// An openai-chat endpoint serves only OpenCode.
		Endpoints: map[string]config.ModelEndpoint{
			"ep-a": {Type: agentapi.EndpointOpenAIChat, BaseURL: "https://models.example.com/v1", Models: []config.EndpointModel{{ID: "model-a"}, {ID: "model-b"}}},
		},
		Profiles: map[string]config.Profile{
			"default": {
				ModelEndpoints: []string{"ep-a"},
				DefaultModel:   "ep-a/model-a",
				Agents:         []string{"build"},
				// Locked keeps the derived rules to the credential rules.
				NetworkProfile: config.NetworkProfileLocked,
			},
		},
	}
	// The Multica host rule keeps the derived rule set non-empty.
	cfg.Multica.ServerURL = "https://multica.example.com"
	cfg.Multica.MaxConcurrency = 3
	cfg.AX.RunDeadline = time.Hour
	cfg.Credentials.Namespace = "creds"
	cfg.AX.TaskMemoryMB = 2048
	cfg.AX.TaskCPUMillis = 2000
	cfg.AX.TaskImage = "repo@sha256:" + strings.Repeat("0", 64)
	cfg.AX.ServerEndpoint = "ax:8080"
	cfg.AX.Atespace = "ate-ax"
	cfg.AgentServerKey = strings.Repeat("k", 32)
	return cfg
}

func newHarness(t *testing.T, cfg config.Config) *harness {
	t.Helper()
	store, err := journal.NewSQLite(context.Background(), filepath.Join(t.TempDir(), "journal.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	return &harness{
		store: store,
		prov:  &fakeAgent{sess: &fakeSession{id: "sess-1"}},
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
		AgentFor:    func(string) (Agent, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
	// The fake WaitIdle blocks until the probe expires when the loop is busy.
	o.recoveredTurnWait = 10 * time.Millisecond
	o.newTaskStartWindow = 0
	return o
}

// runFingerprintFor seeds a journaled fingerprint that matches the task's
// current shape.
func (h *harness) runFingerprintFor(t *testing.T, orch *Orchestrator, task multicaclient.Task) string {
	t.Helper()
	_, spec, _, _, err := orch.planRun(context.Background(), &task)
	require.NoError(t, err)
	return spec.fingerprint
}

func newRecAX() *recAX {
	return &recAX{Client: axtest.New(), failOn: map[string]error{}}
}

// seedTask creates a suspended task in the fake, bypassing any recAX so the
// call log stays clean. It carries the token the bridge would derive.
func seedTask(t *testing.T, sub ax.Client, cfg config.Config, name string) *v1.Task {
	t.Helper()
	if rec, ok := sub.(*recAX); ok {
		sub = rec.Client
	}
	created, err := sub.CreateTask(context.Background(), &v1.Task{
		Metadata: &v1.ObjectMeta{Atespace: cfg.AX.Atespace, Name: name},
		Spec:     &v1.TaskSpec{Env: []*v1.EnvVar{{Name: agentapi.TokenEnv, Value: agentapi.TaskToken(cfg.AgentServerKey, cfg.AX.Atespace, name)}}},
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
		TaskID:      "task-1",
		RuntimeID:   "rt-test",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		Kind:        multicaclient.KindIssue,
		IssueID:     "issue-1",
		IssueTitle:  "Fix the thing",

		IssueAssigneeType: "agent",
		IssueAssigneeID:   "agent-1",
		Repos:             []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:         "mat_supersecret",
	}
}

// taskName is the task name HandleTask derives for task under testConfig's
// runtime identity and the default runtime's harness.
func taskName(task multicaclient.Task) string {
	return taskNameOn(task, agentapi.HarnessOpenCode)
}

// taskNameOn is taskName for a runtime of harness.
func taskNameOn(task multicaclient.Task, harness string) string {
	name, _, err := TaskNameFor(testRuntimeKey, harness, task)
	if err != nil {
		panic(err)
	}
	return name
}

var testRuntimeKey = identity.RuntimeKey("", "")

// seedRun journals a run of task on the default profile's default model.
func seedRun(t *testing.T, h *harness, task multicaclient.Task, fingerprint, providerSessionID string) journal.Run {
	t.Helper()
	model, ok := config.ParseModelRef(h.cfg.Profiles["default"].DefaultModel)
	require.True(t, ok)
	r := journal.Run{
		Endpoint:          model.Endpoint,
		Model:             model.Model,
		Vendor:            endpointVendor(h.cfg.Endpoints[model.Endpoint]),
		ID:                task.TaskID,
		Kind:              task.Kind,
		WorkspaceID:       task.WorkspaceID,
		AgentID:           task.AgentID,
		Profile:           "default",
		Fingerprint:       fingerprint,
		ActorName:         taskName(task),
		ProviderSessionID: providerSessionID,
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

	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Nil(t, r.PendingSubmit)
	require.Equal(t, taskName(task), r.ActorName)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.NotEmpty(t, r.Fingerprint)

	calls := strings.Join(sub.callSnapshot(), ",")
	for _, want := range []string{"GetGateway", "CreateGateway", "CreateTask", "ResumeTask", "SuspendTask"} {
		require.Contains(t, calls, want)
	}
	require.NotContains(t, calls, "DeleteTask")
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")
	requireTaskTurn(t, prompts[0], "Issue ID: "+task.IssueID)
}

// sameChatRuns builds an orchestrator whose first session blocks its stream on
// the returned gate, plus two runs that map to the same chat task.
func sameChatRuns(t *testing.T, h *harness) (*Orchestrator, *traceLog, chan struct{}, multicaclient.Task, multicaclient.Task) {
	t.Helper()
	trace := newTraceLog()
	gate := make(chan struct{})
	first := &fakeSession{
		id: "sess-1", trace: trace, traceName: "first", eventsGate: gate,
		events: []agentapi.Event{turnEnd("1")},
	}
	second := &fakeSession{
		id: "sess-2", trace: trace, traceName: "second",
		events: []agentapi.Event{turnEnd("1")},
	}
	prov := &scriptedAgent{sessions: []Session{first, second}}
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		AX:          newRecAX(),
		Credentials: h.creds,
		AgentFor:    func(string) (Agent, error) { return prov, nil },
		Cfg:         h.cfg,
	})
	newRun := func(id string) multicaclient.Task {
		return multicaclient.Task{
			TaskID: "task-" + id, WorkspaceID: "ws-1",
			AgentID: "agent-1", RuntimeID: "rt-test", Kind: multicaclient.KindChat, ChatSessionID: "chat-1",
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
	_, err := h.store.Run(context.Background(), taskB.TaskID)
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
	_, err := h.store.Run(context.Background(), taskB.TaskID)
	require.Error(t, err, "the waiter expired before the run was journaled")
}

// ensureForTest drives ensureTask with the specs HandleTask would derive.
func (o *Orchestrator) ensureForTest(ctx context.Context, t *testing.T, r *journal.Run, task multicaclient.Task) (Session, bool, error) {
	t.Helper()
	_, spec, rs, _, err := o.planRun(ctx, &task)
	require.NoError(t, err)
	return o.ensureTask(ctx, r, task, rs, spec)
}

// existingTask seeds a journaled run and a suspended AX task for issueTask().
// A matchingFP seeds the current fingerprint, otherwise a stale one.
func existingTask(t *testing.T, h *harness, sub ax.Client, orch *Orchestrator, matchingFP bool, sessionID string) (multicaclient.Task, journal.Run) {
	t.Helper()
	task := issueTask()
	fp := "stale-fingerprint"
	if matchingFP {
		fp = h.runFingerprintFor(t, orch, task)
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

// A task whose token is stale or absent (rotated key, or created before
// tokens existed) is replaced whatever its state.
func TestEnsureTask_StaleTokenReplacesTask(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		setup func(t *testing.T, fake *axtest.FakeClient, h *harness, name string)
	}{
		{"suspended, rotated key", func(_ *testing.T, _ *axtest.FakeClient, h *harness, _ string) {
			h.cfg.AgentServerKey = strings.Repeat("r", 32)
		}},
		{"working, rotated key", func(t *testing.T, fake *axtest.FakeClient, h *harness, name string) {
			require.NoError(t, fake.SetTaskState(ctx, h.cfg.AX.Atespace, name, v1.TaskState_TASK_STATE_WORKING))
			h.cfg.AgentServerKey = strings.Repeat("r", 32)
		}},
		{"no token env", func(t *testing.T, fake *axtest.FakeClient, h *harness, name string) {
			require.NoError(t, fake.DeleteTask(ctx, h.cfg.AX.Atespace, name))
			_, err := fake.CreateTask(ctx, &v1.Task{Metadata: &v1.ObjectMeta{Atespace: h.cfg.AX.Atespace, Name: name}})
			require.NoError(t, err)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			task, r := existingTask(t, h, sub, orch, true, "sess-existing")
			tc.setup(t, sub.Client.(*axtest.FakeClient), h, taskName(task))

			_, fresh, err := h.orchestrator(sub).ensureForTest(ctx, t, &r, task)
			require.NoError(t, err)
			require.True(t, fresh)
			require.Equal(t, recreateCalls, sub.callSnapshot())
		})
	}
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
	h.prov.attachErrs = []error{fmt.Errorf("session expired: %w", agentclient.ErrSessionGone)}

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
		script     func(p *fakeAgent, errs []error)
		wantStart  int
		wantAttach int
		// wantFresh: a run that had to start a new session owns an unknown
		// workspace and bootstraps it.
		wantFresh bool
	}{
		{
			name: "attach", sessionID: "sess-1",
			script:    func(p *fakeAgent, errs []error) { p.attachErrs = errs },
			wantStart: 0, wantAttach: 3,
		},
		{
			name:      "start of a booting agent server",
			script:    func(p *fakeAgent, errs []error) { p.startErrs = errs },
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
	task := issueTask()
	r := seedRun(t, h, task, "fp", "")
	seedTask(t, sub, h.cfg, r.ActorName)
	return h, sub, orch, r
}

// An ambiguous send is resent with the same prompt ID, which the agent
// server admits once.
func TestSubmitTurn_AmbiguousResentWithSameID(t *testing.T) {
	h, _, orch, r := submitFixture(t)
	h.prov.sess.sendErrs = []error{errors.New("router returned HTTP 503")}

	require.NoError(t, orch.submit(context.Background(), &r, h.prov.sess, "do the work"))

	got, err := h.store.Run(context.Background(), r.ID)
	require.NoError(t, err)
	require.Equal(t, statusStreaming, got.Status)
	require.Nil(t, got.PendingSubmit)
	ids := h.prov.sess.promptIDSnapshot()
	require.Len(t, ids, 2)
	require.Equal(t, ids[0], ids[1])
}

// A send error with a live caller context is ambiguous, even when it wraps a
// deadline from the provider's own HTTP client; unconfirmed, it fails the run.
func TestSubmitTurn_AmbiguousNotFoundExpires(t *testing.T) {
	for name, sendErr := range map[string]error{
		"transport":        errors.New("transport failed"),
		"wrapped deadline": fmt.Errorf("http: %w", context.DeadlineExceeded),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecAX()
			orch := h.orchestrator(sub)
			orch.submitInterval = time.Millisecond
			orch.submitAttempts = 2
			task := repoless(issueTask())
			h.prov.sess.sendErrs = []error{sendErr, sendErr}

			require.ErrorIs(t, orch.HandleTask(context.Background(), task), errSubmitUnconfirmed)

			got, err := h.store.Run(context.Background(), task.TaskID)
			require.NoError(t, err)
			require.Equal(t, statusFailed, got.Status)
			require.Nil(t, got.PendingSubmit)
			require.Equal(t, 2, h.prov.sess.promptCount())
			require.Equal(t, []string{"submission unconfirmed"}, supplementNotices(h, task, "submission-unconfirmed"))
			require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, got.ActorName))
		})
	}
}

func TestSubmitTurn_CommitsPendingBeforeSend(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	task.Repos = nil // one prompt only: the task turn

	var seen *journal.Run
	h.prov.sess.onSend = func(string) {
		if seen != nil {
			return
		}
		if r, err := h.store.Run(context.Background(), task.TaskID); err == nil {
			seen = &r
		}
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.NotNil(t, seen, "SendPrompt must observe the committed journal")
	require.Equal(t, statusSubmitting, seen.Status)
	require.NotNil(t, seen.PendingSubmit)
	require.Equal(t, h.prov.sess.promptIDSnapshot()[0], seen.PendingSubmit.PromptID)

	got, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Nil(t, got.PendingSubmit)
}

// handleTwice runs issueTask() to completion, then resets the recorders so
// the second run's calls can be asserted alone.
func handleTwice(t *testing.T, h *harness, sub *recAX, orch *Orchestrator, mutate func(*multicaclient.Task)) multicaclient.Task {
	t.Helper()
	require.NoError(t, orch.HandleTask(context.Background(), issueTask()))
	sub.resetCalls()
	h.prov.sess.resetPrompts()
	second := issueTask()
	second.TaskID = "run-2"
	second.TaskID = "task-2"
	second.PriorSessionID = "sess-1"
	if mutate != nil {
		mutate(&second)
	}
	return second
}

// A failed clone leaves the session pinned; the next run on it clones again
// instead of working in an empty workspace.
func TestHandleTask_FailedCloneRebootstrapsResumedSession(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	h.prov.sess.workspace = &agentapi.Workspace{State: agentapi.WorkspaceFailed, Error: "repository x: git clone failed"}
	require.ErrorContains(t, orch.HandleTask(context.Background(), issueTask()), "git clone failed")

	second := issueTask()
	second.TaskID, second.PriorSessionID = "task-2", "sess-1"
	require.NoError(t, orch.HandleTask(context.Background(), second))

	_, attach := h.prov.counts()
	require.Equal(t, 1, attach, "the run resumes the pinned session")
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped again")
	require.Equal(t, 1, h.prov.sess.promptCount())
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
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Empty(t, h.prov.sess.workspaceSnapshot(), "a resumed task is not bootstrapped")
	requireTaskTurn(t, prompts[0], "Issue ID: "+second.IssueID)

	r, err := h.store.Run(context.Background(), second.TaskID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.Equal(t, statusDone, r.Status)
}

// Switching endpoints starts a new conversation in the same task, with a notice.
func TestHandleTask_EndpointChangeStartsNewConversation(t *testing.T) {
	cfg := testConfig()
	cfg.Endpoints["ep-c"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://other.example.com/v1", Models: []config.EndpointModel{{ID: "model-c"}}}
	p := cfg.Profiles["default"]
	p.ModelEndpoints = []string{"ep-a", "ep-c"}
	cfg.Profiles["default"] = p
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)
	run := func(id, model string) {
		t.Helper()
		task := issueTask()
		task.TaskID, task.PriorSessionID, task.AgentModel = id, "sess-1", model
		h.prov.sess.resetPrompts()
		require.NoError(t, orch.HandleTask(context.Background(), task))
	}
	first := issueTask()
	first.AgentModel = "ep-a/model-a"
	require.NoError(t, orch.HandleTask(context.Background(), first))

	startBefore, attachBefore := h.prov.counts()
	run("run-2", "ep-a/model-b")
	start, attach := h.prov.counts()
	require.Equal(t, [2]int{startBefore, attachBefore + 1}, [2]int{start, attach}, "same endpoint: the session is kept")
	for _, prompt := range h.prov.sess.promptSnapshot() {
		require.NotContains(t, prompt, "starting a new conversation")
	}

	run("run-3", "ep-c/model-c")
	start2, attach2 := h.prov.counts()
	require.Equal(t, [2]int{start + 1, attach}, [2]int{start2, attach2}, "another endpoint: a new session")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask", "the task and its workspace are kept")
	prompts := h.prov.sess.promptSnapshot()
	require.Contains(t, prompts[len(prompts)-1], `The model moved to endpoint "ep-c"; starting a new conversation.`)

	run("run-4", "model-a")
	start3, attach3 := h.prov.counts()
	require.Equal(t, [2]int{start2 + 1, attach2}, [2]int{start3, attach3}, "a bare id resolved on another endpoint: a new session")
	prompts = h.prov.sess.promptSnapshot()
	require.Contains(t, prompts[len(prompts)-1], `The model moved to endpoint "ep-a"; starting a new conversation.`)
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
	second.TaskID, second.PriorSessionID = "task-doc-2", "sess-1"
	second.DocCommentContent = "and the intro"

	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1, "a resumed task is not bootstrapped")
	requireTaskTurn(t, prompts[0], second.DocCommentContent)
	require.Zero(t, h.mc.hydrateCount())
	require.Empty(t, h.mc.statusSnapshot())
	r, err := h.store.Run(context.Background(), second.TaskID)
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
	require.Len(t, prompts, 1)
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")

	r, err := h.store.Run(context.Background(), second.TaskID)
	require.NoError(t, err)
	first, err := h.store.Run(context.Background(), issueTask().TaskID)
	require.NoError(t, err)
	require.NotEmpty(t, r.Fingerprint)
	require.NotEqual(t, first.Fingerprint, r.Fingerprint)
}

func TestHandleTask_SecondRunAttachFailureFallsBackToStart(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, nil)
	startBefore, attachBefore := h.prov.counts()
	h.prov.attachErrs = []error{fmt.Errorf("provider session expired: %w", agentclient.ErrSessionGone)}

	require.NoError(t, orch.HandleTask(context.Background(), second))

	start, attach := h.prov.counts()
	require.Equal(t, attachBefore+1, attach)
	require.Equal(t, startBefore+1, start)
	require.NotContains(t, sub.callSnapshot(), "CreateTask", "the task itself only needed a resume")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")

	r, err := h.store.Run(context.Background(), second.TaskID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
}

// A run that failed before its task was ready journaled nothing to inherit, so
// the next run resumes from the last ready one instead of recreating the task.
func TestHandleTask_UnreadyRunDoesNotRecreateTask(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	second := handleTwice(t, h, sub, orch, nil)
	failed := issueTask()
	failed.TaskID = "task-failed"
	seedRun(t, h, failed, "", "")
	require.NoError(t, h.store.UpdateRun(context.Background(), failed.TaskID, func(r *journal.Run) error {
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
	failed.TaskID = "task-failed"
	seedRun(t, h, failed, "", "")
	sub.resetCalls()

	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")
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
			require.Len(t, prompts, 1)
			require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")
			r, err := h.store.Run(context.Background(), second.TaskID)
			require.NoError(t, err)
			require.Equal(t, statusDone, r.Status)
		})
	}
}

// Agents sharing an issue get their own task and session: neither attaches
// the other's session nor recreates the other's task, even with different
// profile shapes.
func TestHandleTask_AgentsOnOneIssueGetSeparateTasks(t *testing.T) {
	cfg := testConfig()
	cfg.Profiles["fast"] = config.Profile{ModelEndpoints: []string{"ep-a"}, DefaultModel: "ep-a/model-b", NetworkProfile: config.NetworkProfileLocked}
	h := newHarness(t, cfg)
	h.mc.runtimes = []multicaclient.RegisteredRuntime{{ID: "rt-test", Profile: "default", Harness: agentapi.HarnessOpenCode}, {ID: "rt-fast", Profile: "fast", Harness: agentapi.HarnessOpenCode}}
	sub := newRecAX()
	orch := h.orchestrator(sub)
	a := issueTask()
	require.NoError(t, orch.HandleTask(context.Background(), a))

	b := issueTask()
	b.TaskID, b.AgentID, b.RuntimeID = "task-b", "agent-2", "rt-fast"
	b.PriorSessionID = "sess-1" // agent A's session
	sub.resetCalls()
	require.NoError(t, orch.HandleTask(context.Background(), b))
	require.NotEqual(t, taskName(a), taskName(b))
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Contains(t, sub.callSnapshot(), "CreateTask")
	require.Empty(t, h.prov.attachIDs, "agent B never attaches agent A's session")

	a2 := issueTask()
	a2.TaskID, a2.PriorSessionID = "task-a2", "sess-1"
	sub.resetCalls()
	h.prov.sess.resetPrompts()
	require.NoError(t, orch.HandleTask(context.Background(), a2))
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	requireTaskTurn(t, prompts[0], "Issue ID: "+a2.IssueID)

	for _, task := range []multicaclient.Task{a, b, a2} {
		r, err := h.store.Run(context.Background(), task.TaskID)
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

// An agent.model the runtime does not offer falls back to the default.
func TestHandleTask_AgentModel(t *testing.T) {
	cases := []struct {
		name       string
		agentModel string
		wantModel  string
		wantNotice bool
	}{
		{name: "listed", agentModel: "ep-a/model-b", wantModel: "ep-a/model-b"},
		{name: "cold catalog accepts any model", agentModel: "ep-cold/model-z", wantModel: "ep-cold/model-z"},
		{name: "unlisted falls back to the default", agentModel: "ep-a/not-offered", wantModel: "ep-a/model-a", wantNotice: true},
		{name: "unknown endpoint", agentModel: "litellm/model-a", wantModel: "ep-a/model-a", wantNotice: true},
		{name: "bare id on a listing endpoint", agentModel: "model-b", wantModel: "ep-a/model-b"},
		{name: "bare id nowhere listed", agentModel: "model-z", wantModel: "ep-a/model-a", wantNotice: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.Endpoints["ep-cold"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://cold.example.com/v1"}
			p := cfg.Profiles["default"]
			p.ModelEndpoints = []string{"ep-a", "ep-cold"}
			cfg.Profiles["default"] = p
			h := newHarness(t, cfg)
			orch := h.orchestrator(newRecAX())
			task := issueTask()
			task.Repos = nil
			task.AgentModel = tc.agentModel

			require.NoError(t, orch.HandleTask(context.Background(), task))

			require.NotEmpty(t, h.prov.startOpts)
			require.Equal(t, tc.wantNotice, strings.Contains(h.prov.sess.promptSnapshot()[0], "not offered by this runtime"))
			cfgs := h.prov.sess.configSnapshot()
			require.Len(t, cfgs, 1)
			ep, id, _ := strings.Cut(tc.wantModel, "/")
			require.Equal(t, ep, cfgs[0].Endpoint.Name)
			require.Equal(t, id, cfgs[0].Endpoint.Model)
			r, err := h.store.Run(context.Background(), task.TaskID)
			require.NoError(t, err)
			require.Equal(t, []string{ep, id, endpointVendor(cfg.Endpoints[ep])}, []string{r.Endpoint, r.Model, r.Vendor},
				"the journal records the model the run uses")
		})
	}
}

// Without a default the first static model runs.
func TestHandleTask_DefaultModel(t *testing.T) {
	cfg := testConfig()
	p := cfg.Profiles["default"]
	p.DefaultModel = ""
	cfg.Profiles["default"] = p
	h := newHarness(t, cfg)
	orch := h.orchestrator(newRecAX())
	task := repoless(issueTask())
	require.NoError(t, orch.HandleTask(context.Background(), task))
	e := h.prov.sess.lastConfig(t).Endpoint
	require.Equal(t, "ep-a/model-a", e.Name+"/"+e.Model)
}

// The gateway carries every endpoint's credential, so switching endpoints
// reuses the task.
func TestHandleTask_ModelSwitchReusesTask(t *testing.T) {
	cfg := testConfig()
	cfg.Endpoints["ep-b"] = config.ModelEndpoint{Type: agentapi.EndpointAnthropic, BaseURL: "https://claude.example.com", Models: []config.EndpointModel{{ID: "claude-x"}}}
	p := cfg.Profiles["default"]
	p.ModelEndpoints = []string{"ep-a", "ep-b"}
	cfg.Profiles["default"] = p
	h := newHarness(t, cfg)
	sub := newRecAX()
	orch := h.orchestrator(sub)

	first := issueTask()
	first.AgentModel = "ep-a/model-a"
	require.NoError(t, orch.HandleTask(context.Background(), first))
	e := h.prov.sess.lastConfig(t).Endpoint
	require.Equal(t, "ep-a/model-a", e.Name+"/"+e.Model)

	second := issueTask()
	second.TaskID, second.PriorSessionID = "task-2", "sess-1"
	second.AgentModel = "ep-b/claude-x"
	sub.resetCalls()
	require.NoError(t, orch.HandleTask(context.Background(), second))
	require.NotContains(t, sub.callSnapshot(), "CreateTask")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Empty(t, h.prov.attachIDs)
	require.Len(t, h.prov.startOpts, 2, "another endpoint gets a new session")
	cfgs := h.prov.sess.configSnapshot()
	require.Equal(t, "ep-b", cfgs[len(cfgs)-1].Endpoint.Name)
	require.Equal(t, "claude-x", cfgs[len(cfgs)-1].Endpoint.Model)
	require.Equal(t, "https://claude.example.com", cfgs[len(cfgs)-1].Endpoint.BaseURL)
	require.Equal(t, "x-api-key", cfgs[len(cfgs)-1].Endpoint.AuthHeader)

	r1, err := h.store.Run(context.Background(), first.TaskID)
	require.NoError(t, err)
	r2, err := h.store.Run(context.Background(), second.TaskID)
	require.NoError(t, err)
	require.Equal(t, r1.Fingerprint, r2.Fingerprint)
	require.Equal(t, taskNameOn(second, agentapi.HarnessOpenCode), r2.ActorName)

	// A new endpoint adds a credential rule, so the task is replaced.
	cfg.Endpoints["ep-c"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://other.example.com/v1"}
	p.ModelEndpoints = append(p.ModelEndpoints, "ep-c")
	cfg.Profiles["default"] = p
	require.NoError(t, orch.ReloadConfig(cfg))
	third := issueTask()
	third.TaskID = "task-3"
	sub.resetCalls()
	require.NoError(t, orch.HandleTask(context.Background(), third))
	require.Contains(t, sub.callSnapshot(), "DeleteTask")
	require.Contains(t, sub.callSnapshot(), "CreateTask")
}

// Each harness keeps its own task: rebinding the agent to another harness of
// its profile leaves the old task alone, and switching back reuses it.
func TestHandleTask_HarnessSwitchKeepsEachTask(t *testing.T) {
	cfg := testConfig()
	cfg.Endpoints["claude"] = config.ModelEndpoint{Type: agentapi.EndpointAnthropic, Models: []config.EndpointModel{{ID: "claude-x"}}}
	p := cfg.Profiles["default"]
	p.ModelEndpoints = []string{"ep-a", "claude"}
	p.Agents = nil
	cfg.Profiles["default"] = p
	h := newHarness(t, cfg)
	h.mc.runtimes = []multicaclient.RegisteredRuntime{
		{ID: "rt-test", Profile: "default", Harness: agentapi.HarnessOpenCode, Provider: "opencode"},
		{ID: "rt-claude", Profile: "default", Harness: agentapi.HarnessClaudeCode, Provider: "claude"},
	}
	sub := newRecAX()
	orch := h.orchestrator(sub)
	run := func(runID, runtimeID string) (journal.Run, string) {
		task := repoless(issueTask())
		task.TaskID, task.RuntimeID = runID, runtimeID
		sub.resetCalls()
		require.NoError(t, orch.HandleTask(context.Background(), task))
		r, err := h.store.Run(context.Background(), runID)
		require.NoError(t, err)
		prompts := h.prov.sess.promptSnapshot()
		return r, prompts[len(prompts)-1]
	}
	const notice = "This agent now runs on %s; it uses that harness's own workspace."

	claude, prompt := run("run-1", "rt-claude")
	require.NotContains(t, prompt, "This agent now runs on")

	opencode, prompt := run("run-2", "rt-test")
	require.NotEqual(t, claude.ActorName, opencode.ActorName)
	require.Contains(t, sub.callSnapshot(), "CreateTask")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	_, err := sub.GetTask(context.Background(), h.cfg.AX.Atespace, claude.ActorName)
	require.NoError(t, err, "the Claude Code task keeps its workspace")
	require.Contains(t, prompt, fmt.Sprintf(notice, "OpenCode"))

	back, prompt := run("run-3", "rt-claude")
	require.Equal(t, claude.ActorName, back.ActorName)
	require.NotContains(t, sub.callSnapshot(), "CreateTask", "switching back resumes the first task")
	require.NotContains(t, sub.callSnapshot(), "DeleteTask")
	require.Contains(t, prompt, fmt.Sprintf(notice, "Claude Code"))

	_, prompt = run("run-4", "rt-claude")
	require.NotContains(t, prompt, "This agent now runs on", "staying on a harness adds no notice")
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
	require.Empty(t, unsupportedFeatureNotices(issueTask(), agentapi.HarnessOpenCode))
}

func TestEnsureTask_SquadAlwaysFresh(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)

	task := multicaclient.Task{
		TaskID:      "task-squad",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		RuntimeID:   "rt-test",
		Kind:        multicaclient.KindSquad,
		IssueID:     "issue-squad",
		Repos:       []multicaclient.Repo{{URL: "https://github.com/acme/repo.git", Name: "repo"}},
		AuthToken:   "mat_supersecret",
	}
	prior := task
	prior.TaskID = "task-squad-0"
	r := seedRun(t, h, prior, h.runFingerprintFor(t, orch, task), "sess-squad-old")
	updateRun(t, h, r.ID, func(rr *journal.Run) error { rr.ActorName = taskName(task); return nil })
	seedTask(t, sub, h.cfg, taskName(task))

	h.prov.sess.eventScripts = [][]agentapi.Event{
		{msg("7", "OUTCOME: no_action"), msg("8", "REASON: nothing to do"), turnEndText("9", "OUTCOME: no_action\nREASON: nothing to do")},
	}
	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, append(slices.Clone(recreateCalls), "SuspendTask"), sub.callSnapshot(),
		"squad tasks are recreated even with a matching fingerprint")
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")

	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
}

func TestTaskNameFor(t *testing.T) {
	cases := []struct {
		name string
		task multicaclient.Task
		want string
	}{
		{"issue id", multicaclient.Task{Kind: multicaclient.KindIssue, AgentID: "agent-9", IssueID: "issue-9", TaskID: "task-9"}, "multica-rt-issue-agent-9-opencode-issue-9"},
		{"issue fallback", multicaclient.Task{Kind: multicaclient.KindIssue, AgentID: "agent-9", TaskID: "task-9"}, "multica-rt-issue-agent-9-opencode-task-9"},
		{"chat session", multicaclient.Task{Kind: multicaclient.KindChat, ChatSessionID: "chat-9", TaskID: "task-9"}, "multica-rt-chat-opencode-chat-9"},
		{"chat fallback", multicaclient.Task{Kind: multicaclient.KindChat, TaskID: "task-9"}, "multica-rt-chat-opencode-task-9"},
		{"squad", multicaclient.Task{Kind: multicaclient.KindSquad, TaskID: "task-9"}, "multica-rt-squad-opencode-task-9"},
		// One task per quick-create run, even when a parent issue is set.
		{"quick-create", multicaclient.Task{Kind: multicaclient.KindQuickCreate, TaskID: "task-9", ParentIssueID: "issue-9"}, "multica-rt-quick-create-opencode-task-9"},
		{"autopilot", multicaclient.Task{Kind: multicaclient.KindAutopilot, AgentID: "agent-9", TaskID: "task-9", AutopilotRunID: "ar-9"}, "multica-rt-autopilot-opencode-task-9"},
		{"doc", multicaclient.Task{Kind: multicaclient.KindDoc, AgentID: "agent-9", TaskID: "task-9", DocID: "doc-9"}, "multica-rt-doc-agent-9-opencode-doc-9"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := TaskNameFor("rt", "opencode", tc.task)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// An unknown kind fails the claim instead of guessing a task name.
func TestTaskNameFor_UnknownKind(t *testing.T) {
	_, _, err := TaskNameFor("rt", "opencode", multicaclient.Task{Kind: "poll", TaskID: "task-9"})
	require.ErrorContains(t, err, `unknown task kind "poll"`)
}

// An over-long entity ID is shortened deterministically, and distinct IDs
// never collapse onto one name.
func TestTaskNameFor_NameLengthLimitIsDeterministic(t *testing.T) {
	name := func(issueID string) string {
		got, _, err := TaskNameFor("rt", "opencode", multicaclient.Task{Kind: multicaclient.KindIssue, AgentID: "agent-9", IssueID: issueID, TaskID: "task-9"})
		require.NoError(t, err)
		return got
	}
	long := strings.Repeat("a", 60)
	first := name(long)
	require.Equal(t, first, name(long))
	require.LessOrEqual(t, len(first), 63)
	require.True(t, strings.HasPrefix(first, "multica-rt-issue-agent-9-opencode-aaa"), first)
	require.NotEqual(t, first, name(strings.Repeat("b", 60)))
}

// Real UUIDs always overflow the label limit; the hashed name still tells
// agents and issues apart, and the AX session ID stays the issue.
func TestTaskNameFor_IssueTaskPerAgent(t *testing.T) {
	const issueID = "0b7c3d4e-1111-4222-8333-944455556666"
	name := func(agentID string) (string, string) {
		got, entityID, err := TaskNameFor(identity.RuntimeKey("ws", "bridge"), "opencode", multicaclient.Task{Kind: multicaclient.KindIssue, AgentID: agentID, IssueID: issueID})
		require.NoError(t, err)
		require.NoError(t, ax.ValidateName(got))
		return got, entityID
	}
	a, entityID := name("1a2b3c4d-aaaa-4bbb-8ccc-0123456789ab")
	b, _ := name("1a2b3c4d-aaaa-4bbb-8ccc-0123456789ac")
	again, _ := name("1a2b3c4d-aaaa-4bbb-8ccc-0123456789ab")
	require.Equal(t, a, again)
	require.NotEqual(t, a, b, "agents differing past the truncation point get distinct tasks")
	require.Equal(t, issueID, entityID)

	_, _, err := TaskNameFor("rt", "opencode", multicaclient.Task{Kind: multicaclient.KindIssue, IssueID: "issue-9"})
	require.Error(t, err, "an issue claim without an agent has no task")
}

// A doc task is shared by every run of one agent on one doc, an autopilot task
// is distinct per run.
func TestTaskNameFor_DocPerAgentAutopilotPerRun(t *testing.T) {
	name := func(task multicaclient.Task) string {
		got, _, err := TaskNameFor(identity.RuntimeKey("ws", "bridge"), "opencode", task)
		require.NoError(t, err)
		require.NoError(t, ax.ValidateName(got))
		return got
	}
	const doc = "0b7c3d4e-1111-4222-8333-944455556666"
	docRun := func(agentID, taskID string) multicaclient.Task {
		return multicaclient.Task{Kind: multicaclient.KindDoc, AgentID: agentID, RuntimeID: "rt-test", TaskID: taskID, DocID: doc}
	}
	agentA, agentB := "1a2b3c4d-aaaa-4bbb-8ccc-0123456789ab", "1a2b3c4d-aaaa-4bbb-8ccc-0123456789ac"
	require.Equal(t, name(docRun(agentA, "task-1")), name(docRun(agentA, "task-2")))
	require.NotEqual(t, name(docRun(agentA, "task-1")), name(docRun(agentB, "task-1")))
	_, entityID, err := TaskNameFor("rt", "opencode", docRun(agentA, "task-1"))
	require.NoError(t, err)
	require.Equal(t, doc, entityID)

	autopilotRun := func(taskID string) multicaclient.Task {
		return multicaclient.Task{Kind: multicaclient.KindAutopilot, AgentID: agentA, RuntimeID: "rt-test", TaskID: taskID, AutopilotRunID: "ar-1"}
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
			_, err := h.store.Run(context.Background(), task.TaskID)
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

// A sole repository is checked out into the workdir and several side by
// side; the agent server's notices reach the task prompt.
func TestBootstrap_RequestsWorkspace(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	task := issueTask()
	h.prov.sess.workspace = &agentapi.Workspace{State: agentapi.WorkspaceReady, Notices: []string{"repository \"x\" was skipped"}}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.Equal(t, [][]agentapi.Repo{{{URL: task.Repos[0].URL}}}, h.prov.sess.workspaceSnapshot())
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Contains(t, prompts[0], "Multica runtime notices")
	require.Contains(t, prompts[0], `repository "x" was skipped`)

	h = newHarness(t, testConfig())
	orch = h.orchestrator(newRecAX())
	task.Repos = []multicaclient.Repo{{URL: "https://github.com/acme/api.git", Name: "api"}, {URL: "https://github.com/acme/web.git", Ref: "main", Name: "web"}}
	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.Equal(t, [][]agentapi.Repo{{{URL: "https://github.com/acme/api.git", Dir: "api"}, {URL: "https://github.com/acme/web.git", Ref: "main", Dir: "web"}}},
		h.prov.sess.workspaceSnapshot())
}

// A preparation outlasting several status polls is waited out by one /wait
// request, not one per poll.
func TestPrepareWorkspace_SlowPreparationWaitsOnce(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	orch.taskStatusInterval = 5 * time.Millisecond
	sess := h.prov.sess
	sess.workspaceHang = true
	time.AfterFunc(50*time.Millisecond, func() {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		sess.finishPreparing()
	})

	ws, err := orch.prepareWorkspace(context.Background(), &journal.Run{ID: issueTask().TaskID}, sess, nil)
	require.NoError(t, err)
	require.Equal(t, agentapi.WorkspaceReady, ws.State)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	require.Equal(t, 1, sess.waitCalls)
}

// Every repository layout has its own fingerprint field.
func TestReposKeyLayouts(t *testing.T) {
	api := multicaclient.Repo{URL: "https://github.com/acme/api.git", Name: "api"}
	web := multicaclient.Repo{URL: "https://github.com/acme/web", Ref: "release/1.x", Name: "web"}

	keys := map[string]bool{}
	for _, repos := range [][]multicaclient.Repo{nil, {api}, {web}, {api, web}, {web, api}} {
		keys[string(reposKey(repos))] = true
	}
	require.Len(t, keys, 5)
}

func TestFail_DoesNotClobberTerminalStatuses(t *testing.T) {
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
			ID: id, Kind: multicaclient.KindIssue, Profile: "default",
			Deadline: time.Now().Add(time.Hour), Status: st,
		}))
		_, err := orch.fail(ctx, &journal.Run{ID: id}, "", "")
		require.NoError(t, err)
		got, err := h.store.Run(ctx, id)
		require.NoError(t, err)
		require.Equal(t, want, got.Status, st)
	}
}

// failOnStatusStore fails every UpdateRun that would move a run to status.
type failOnStatusStore struct {
	journal.Store
	status journal.RunStatus
}

func (s *failOnStatusStore) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	return s.Store.UpdateRun(ctx, id, func(r *journal.Run) error {
		if err := fn(r); err != nil {
			return err
		}
		if r.Status == s.status {
			return fmt.Errorf("journal: simulated %s-mark failure", s.status)
		}
		return nil
	})
}

// A failed live run suspends its task even when its failed mark cannot be
// written.
func TestHandleTask_FailureSuspendsWithoutFailedMark(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	orch := h.orchestrator(sub)
	orch.store = &failOnStatusStore{Store: h.store, status: statusFailed}
	orch.transcriptBackoff = time.Millisecond
	h.mc.postErrs = slices.Repeat([]error{errors.New("boom")}, 6)
	h.prov.sess.events = []agentapi.Event{msg("1", "hi")}
	task := chatRun()

	require.Error(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.NotEqual(t, statusFailed, r.Status)
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, r.ActorName))
}

// A failed live run whose task vanished keeps the task's activity row, so the
// TTL sweep still removes what is left of it.
func TestHandleTask_FailureKeepsVanishedTaskActivity(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecAX()
	sub.failOn = map[string]error{"SuspendTask": ax.ErrNotFound}
	orch := h.orchestrator(sub)
	orch.transcriptBackoff = time.Millisecond
	h.mc.postErrs = slices.Repeat([]error{errors.New("boom")}, 6)
	h.prov.sess.events = []agentapi.Event{msg("1", "hi")}
	task := chatRun()

	require.Error(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
	actors, err := h.store.Actors(context.Background())
	require.NoError(t, err)
	require.Contains(t, actors, r.ActorName)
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

	r, err := h.store.Run(context.Background(), task.TaskID)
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
		"creds", config.GitCredentialRef("creds", "default", "github.com").Secret, "token", kube.PlaceholderSecretValue))

	rules, err := orch.deriveRules(context.Background(), orch.liveConfig(), taskName(task), "default", config.Binding{}, task.AgentID)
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
	cfg.Endpoints = nil
	o := New(Deps{Cfg: cfg, AX: newRecAX(), Credentials: &fakeCredentials{}})

	_, err := o.deriveRules(context.Background(), o.liveConfig(), "multica-chat-chat-1", "default", config.Binding{}, "agent-1")
	require.ErrorContains(t, err, "derive gateway rules")
}

// A credential-store read failure must never be mistaken for "no credential",
// which would silently downgrade the host to a pass-through rule.
func TestDeriveGatewayRules_CredentialStoreFailureFailsClaim(t *testing.T) {
	h := newHarness(t, egressConfig())
	orch := h.orchestrator(newRecAX())
	boom := errors.New("kubernetes unavailable")
	h.creds.getErr = boom

	_, err := orch.deriveRules(context.Background(), orch.liveConfig(), "multica-issue-issue-1", "default", config.Binding{}, "agent-1")
	require.ErrorIs(t, err, boom)
}

// Once CompleteTask succeeded the remote outcome is authoritative: a failing
// done mark must never turn into a FailTask.
func TestClaimLoop_CompletedTaskIsNeverFailedAfterDoneMarkFails(t *testing.T) {
	h := newHarness(t, testConfig())
	h.mc.claimQueue = []multicaclient.Task{chatTask()}
	orch := New(Deps{
		Store:       &failOnStatusStore{Store: h.store, status: statusDone},
		Multica:     h.mc,
		AX:          newRecAX(),
		Credentials: h.creds,
		AgentFor:    func(string) (Agent, error) { return h.prov, nil },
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
	stalled := make(chan agentapi.Event)
	defer close(stalled)
	h.prov = &fakeAgent{sess: &fakeSession{id: "sess-1", eventsCh: stalled}}
	sub := newRecAX()
	orch := h.orchestrator(sub)
	task := chatTask()
	h.mc.claimQueue = []multicaclient.Task{task}

	require.NoError(t, orch.ClaimLoop(context.Background()))

	require.Eventually(t, func() bool {
		r, err := h.store.Run(context.Background(), task.TaskID)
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
	require.Len(t, prompts, 1)
	require.Len(t, h.prov.sess.workspaceSnapshot(), 1, "the workspace is bootstrapped")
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
	fp := h.runFingerprintFor(t, orch, task)
	priorTask := task
	priorTask.TaskID = "task-prior"
	seedRun(t, h, priorTask, fp, "sess-1")
	seedTask(t, sub, h.cfg, taskName(task))
	task.PriorSessionID = "sess-1"
	h.prov.attachErr = errors.New("router unreachable")

	require.ErrorContains(t, orch.HandleTask(context.Background(), task), "router unreachable")

	calls := sub.callSnapshot()
	require.Contains(t, calls, "ResumeTask")
	require.Contains(t, calls, "SuspendTask")
	require.Equal(t, v1.TaskState_TASK_STATE_SUSPENDED, taskState(t, sub, h.cfg, taskName(task)))
	r, err := h.store.Run(context.Background(), task.TaskID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
}

// The failure mark is often written after the run deadline expired, so it must
// not depend on the run context.
func TestFail_SurvivesExpiredContext(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	require.NoError(t, h.store.CreateRun(context.Background(), journal.Run{
		ID: "run-x", Kind: multicaclient.KindIssue, Profile: "default",
		Deadline: time.Now().Add(time.Hour), Status: statusStreaming,
	}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := orch.fail(ctx, &journal.Run{ID: "run-x"}, "", "")
	require.NoError(t, err)

	got, err := h.store.Run(context.Background(), "run-x")
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
}

// fakeCatalog serves fixed catalogs; an endpoint it lacks is still cold.
type fakeCatalog map[string][]config.EndpointModel

func (c fakeCatalog) Models(endpoint string) ([]config.EndpointModel, bool) {
	m, ok := c[endpoint]
	return m, ok
}

func (c fakeCatalog) Wait(_ context.Context, endpoint string) ([]config.EndpointModel, bool) {
	return c.Models(endpoint)
}

func (fakeCatalog) Err(string) string { return "" }

// errCatalog is a cold catalog whose discovery failed with errs.
type errCatalog struct {
	fakeCatalog
	errs map[string]string
}

func (c errCatalog) Err(endpoint string) string { return c.errs[endpoint] }
