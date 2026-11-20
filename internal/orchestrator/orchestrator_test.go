package orchestrator

import (
	"context"
	"encoding/json"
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

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
	"github.com/fayusohenson/multica-substrate/internal/substrate/substratetest"
)

type recSubstrate struct {
	substrate.Client
	mu       sync.Mutex
	calls    []string
	failOn   map[string]error
	created  []createdActor
	policies []policyWrite
	// suspendCtxErrs records ctx.Err() at each SuspendActor call, mirroring
	// real transport behavior (a call on an expired context fails).
	suspendCtxErrs []error
}

type createdActor struct {
	name     string
	template string
}

type policyWrite struct {
	actor string
	rules []substrate.EgressRule
}

func (r *recSubstrate) record(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, name)
	if err, ok := r.failOn[name]; ok {
		return err
	}
	return nil
}

func (r *recSubstrate) callSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

func (r *recSubstrate) resetCalls() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = nil
}

func (r *recSubstrate) ActorState(ctx context.Context, name string) (substrate.ActorState, error) {
	if err := r.record("ActorState"); err != nil {
		return substrate.ActorState{}, err
	}
	return r.Client.ActorState(ctx, name)
}

func (r *recSubstrate) CreateActor(ctx context.Context, name, template string) error {
	if err := r.record("CreateActor"); err != nil {
		return err
	}
	r.mu.Lock()
	r.created = append(r.created, createdActor{name: name, template: template})
	r.mu.Unlock()
	return r.Client.CreateActor(ctx, name, template)
}

func (r *recSubstrate) EnsureEgressPolicy(ctx context.Context, actorName string, rules []substrate.EgressRule) error {
	if err := r.record("EnsureEgressPolicy"); err != nil {
		return err
	}
	r.mu.Lock()
	r.policies = append(r.policies, policyWrite{actor: actorName, rules: append([]substrate.EgressRule(nil), rules...)})
	r.mu.Unlock()
	return r.Client.EnsureEgressPolicy(ctx, actorName, rules)
}

func (r *recSubstrate) createdSnapshot() []createdActor {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]createdActor(nil), r.created...)
}

func (r *recSubstrate) policySnapshot() []policyWrite {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]policyWrite(nil), r.policies...)
}

func (r *recSubstrate) ResumeActor(ctx context.Context, name string) (substrate.ActorState, error) {
	if err := r.record("ResumeActor"); err != nil {
		return substrate.ActorState{}, err
	}
	return r.Client.ResumeActor(ctx, name)
}

func (r *recSubstrate) SuspendActor(ctx context.Context, name string, sync bool) error {
	if err := r.record("SuspendActor"); err != nil {
		return err
	}
	r.mu.Lock()
	r.suspendCtxErrs = append(r.suspendCtxErrs, ctx.Err())
	r.mu.Unlock()
	return r.Client.SuspendActor(ctx, name, sync)
}

func (r *recSubstrate) suspendCtxErr(n int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n >= len(r.suspendCtxErrs) {
		return fmt.Errorf("no SuspendActor call #%d recorded", n+1)
	}
	return r.suspendCtxErrs[n]
}

func (r *recSubstrate) DeleteActor(ctx context.Context, name string) error {
	if err := r.record("DeleteActor"); err != nil {
		return err
	}
	return r.Client.DeleteActor(ctx, name)
}

func (r *recSubstrate) RevertActor(ctx context.Context, name string) error {
	if err := r.record("RevertActor"); err != nil {
		return err
	}
	return r.Client.RevertActor(ctx, name)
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

	// events is the scripted stream delivered by Events when no per-call script
	// is queued. When events, eventScripts and eventsCh are all nil, Events
	// delivers one turn_end so end-to-end tests reach finalization.
	events []provider.Event
	// Per-Events-call scripts (n-1 indexed), then falls back to events; fresh actors need two calls (bootstrap drain, task turn).
	eventScripts [][]provider.Event
	// eventCalls counts Events invocations and sinceIDs records the cursor each
	// call resumed from.
	eventCalls int
	sinceIDs   []string
	// defaultSeq is the base for the synthetic turn_end IDs delivered when no
	// script is configured. It starts at wall-clock nanoseconds so a freshly
	// created fake session (same stable ID) still produces IDs greater than a
	// prior session's, mirroring a durable sequence that only grows.
	defaultSeq  int64
	latestID    string
	latestErr   error
	latestCalls int
	// Returned verbatim; a stalled stream stays open until the caller's context expires.
	eventsCh chan provider.Event
	// When eventsCh is set, the first Events call gets eventsCh and each
	// subsequent call gets the next extraCh entry, in order (scripting a
	// re-opened stream after a reconnect); when exhausted, eventsCh is served
	// again. Extra channels are returned verbatim (no default turn_end).
	extraCh     []<-chan provider.Event
	extraServed int
	eventsGate  <-chan struct{}
	// true = turn settled while away; false+waitErr = probe error; default blocks until the budget expires (turn still running).
	waitIdle  bool
	waitErr   error
	lastSince string
	trace     *traceLog
	traceName string

	// Scripts FileContent per path; fileErrors is consumed one entry per read attempt.
	fileContent map[string][]byte
	fileErrors  map[string][]error
	fileCalls   map[string]int
	// WriteFile records workspace writes for materialization assertions.
	writes map[string][]byte
	// writeErr fails every WriteFile when set.
	writeErr error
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
			// Record turn_end before delivery so completion ordering is
			// deterministic relative to the next run's prompt.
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

// eventCallCount returns how many times Events was invoked.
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

// WriteFile records workspace writes so materialization tests can read back
// what the bridge wrote.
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

// WaitIdle mirrors the provider's recovery probe. The default blocks until
// the context expires (a busy agent loop), which keeps the streaming recovery
// path; tests set waitIdle to script a turn that settled while away.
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
	// startErrs is indexed by Start call; beyond the slice startErr applies.
	startErrs []error
	attachErr error
	// attachErrs is indexed by Attach call; beyond the slice attachErr applies.
	attachErrs []error
	startOpts  []provider.SessionOpts
	attachIDs  []string
}

func (p *fakeProvider) Name() string { return "fake" }

// liveSession replaces a closed session with a fresh handle, mirroring how a
// suspended/resumed actor's provider session is re-attached or re-created. The
// session ID is stable so journal assertions keep working.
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

func (p *fakeProvider) Attach(_ context.Context, sessionID string, _ provider.SessionOpts) (provider.Session, error) {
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

// fakeMultica records transcript posts, heartbeats, failures and claims. Every
// unwired method panics through the nil embedded Client, which is intentional:
// a test that reaches an unexpected surface fails loudly.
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
	canceled   []multicaclient.Task
	claimQueue []multicaclient.Task
	claimCh    chan struct{}
	// failCtxErrs records ctx.Err() at each FailTask call, mirroring real
	// transport behavior (a report on an expired context cannot be sent).
	failCtxErrs []error

	// Zero value reads as "running".
	taskStatus      string
	taskStatusErr   error
	taskStatusCalls int

	// Issue/squad surface calls. The zero values are the healthy defaults:
	// hydration returns revision 7 with status in_progress, and every surface
	// call succeeds without touching the network.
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

	// Attachment and artifact surfaces. The zero values are healthy: metadata
	// reads resolve from attachmentMeta, byte reads return attachmentData, and
	// uploads succeed with uploadID (default "att-uploaded").
	attachmentMeta     map[string]multicaclient.AttachmentRef
	attachmentData     map[string][]byte
	attachmentGetErr   map[string]error
	attachmentFetchErr map[string]error
	attachmentGets     int
	attachmentFetches  int
	// resolveHook runs inside GetAttachment, so a pipeline test can assert the
	// task token was already written.
	resolveHook func()
	uploads     []uploadCall
	uploadCalls int
	uploadErrs  []error
	uploadID    string

	// Model-catalog reports answered from a heartbeat ack's pending request.
	modelReports []modelReport
	// heartbeatAck is returned by Heartbeat; zero means no pending work.
	heartbeatAck multicaclient.HeartbeatAck
	// skillBundles scripts ResolveSkillBundle by ref id.
	skillBundles map[string]multicaclient.Skill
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

func (f *fakeMultica) Heartbeat(_ context.Context) (multicaclient.HeartbeatAck, error) {
	f.mu.Lock()
	f.heartbeats++
	ack := f.heartbeatAck
	ch := f.heartbeatCh
	f.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return ack, nil
}

func (f *fakeMultica) RuntimeID() string { return "rt-test" }

func (f *fakeMultica) ReportModelList(_ context.Context, runtimeID, requestID string, models []multicaclient.ModelEntry, supported bool, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modelReports = append(f.modelReports, modelReport{runtimeID: runtimeID, requestID: requestID, models: models, supported: supported, errMsg: errMsg})
	return nil
}

type modelReport struct {
	runtimeID string
	requestID string
	models    []multicaclient.ModelEntry
	supported bool
	errMsg    string
}

// ResolveSkillBundle returns scripted bundles by ref id.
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
	// Match the real client: task-scoped token, no PAT fallback.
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
	// Match the real client: task-scoped token, no PAT fallback.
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
	// Match the real client: task-scoped token, no PAT fallback.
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

// Defaults: revision 7, in_progress — mirroring an issue moved after hydration.
func (f *fakeMultica) HydrateIssue(_ context.Context, task multicaclient.Task) (multicaclient.Task, multicaclient.Issue, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hydrateCalls++
	// Match the real client: task-scoped token, no PAT fallback.
	if task.AuthToken == "" {
		return task, multicaclient.Issue{}, multicaclient.ErrTaskCredentialRequired
	}
	if f.hydrateErr != nil {
		return task, multicaclient.Issue{}, f.hydrateErr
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
	return task, multicaclient.Issue{ID: task.IssueID, Status: status, Revision: 7}, nil
}

func (f *fakeMultica) hydrateCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hydrateCalls
}

// Unknown id → 404 like the real endpoint.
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

// Scripted bytes, honoring the client's 5 MiB cap.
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

// uploadErrs is indexed by attempt.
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

// Sequential handler invocation; the handler's semaphore is what the concurrency-bound test exercises.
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
	for _, w := range slices.Backward(f.writes) {
		if w.namespace == ns && w.name == name && w.key == key {
			return w.value, nil
		}
	}
	return "", fmt.Errorf("substrate: get secret %s/%s: %w", ns, name, substrate.ErrNotFound)
}

// EnsureSecretIfKeyAbsent mirrors the real semantics against the recorded
// writes: the key is written only when absent, and an existing value is
// returned untouched.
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

// expectedTaskPrompt is the full task-turn prompt HandleTask submits: the
// composed task prompt plus the environment-notes block (issue and squad
// runs). Tests that assert prompts must build them the same way.
func expectedTaskPrompt(cfg config.Config, task multicaclient.Task) string {
	prompt := multicaclient.ComposePrompt(task)
	if notes := BuildEnvNotes(cfg.Profiles["default"], task.Kind); notes != "" {
		prompt += "\n\n" + notes
	}
	return prompt
}

func testConfig() config.Config {
	cfg := config.Config{
		Profiles: map[string]config.Profile{
			"default": {
				ActorTemplate: "tmpl-a",
				Model:         "model-a",
				Agents:        []string{"build"},
				// network_profile locked: these tests assert the
				// credential-rule shapes; the developer preset is covered
				// in substrate's egresspreset_test.go.
				NetworkProfile: config.NetworkProfileLocked,
			},
		},
		DefaultProfile: "default",
	}
	cfg.Substrate.RunDeadline = time.Hour
	cfg.Substrate.CredentialNamespace = "creds"
	// A digest-pinned image: the claim path ensures the versioned template
	// before actor creation, and the fake rejects a non-digest image.
	cfg.Substrate.ActorImage = "repo@sha256:" + strings.Repeat("0", 64)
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

func (h *harness) orchestrator(sub substrate.Client) *Orchestrator {
	return New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   sub,
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
}

// fingerprintProfile resolves a profile the way the orchestrator does before
// fingerprinting: the base actor_template name is replaced by the versioned
// template name.
func (h *harness) fingerprintProfile(name string) config.Profile {
	p := h.cfg.Profiles[name]
	spec, _, err := substrate.ActorTemplateSpec(h.cfg, p.ActorTemplate)
	if err != nil {
		panic(err)
	}
	p.ActorTemplate = spec.Name
	return p
}

func newRecSubstrate() *recSubstrate {
	return &recSubstrate{Client: substratetest.New(), failOn: map[string]error{}}
}

func issueTask() multicaclient.Task {
	return multicaclient.Task{
		RunID:       "run-1",
		TaskID:      "task-1",
		RuntimeID:   "rt-1",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		Kind:        "issue",
		IssueID:     "issue-1",
		IssueTitle:  "Fix the thing",
		RepoURL:     "https://github.com/acme/repo.git",
		Branch:      "main",
		AuthToken:   "mat_supersecret",
	}
}

func actorName(task multicaclient.Task) string {
	switch task.Kind {
	case "chat":
		return "multica-chat-" + task.ChatSessionID
	case "squad":
		return "multica-squad-" + task.TaskID
	default:
		return "multica-issue-" + task.IssueID
	}
}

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
		ActorName:         actorName(task),
		ProviderSessionID: providerSessionID,
		Payload:           json.RawMessage(`{}`),
		Deadline:          time.Now().UTC().Add(time.Hour),
		Status:            statusClaimed,
	}
	require.NoError(t, h.store.CreateRun(context.Background(), r))
	return r
}

func TestHandleTask_FreshActorFlow(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, r.Status)
	require.Nil(t, r.PendingSubmit)
	require.Equal(t, actorName(task), r.ActorName)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.Equal(t, journal.Fingerprint("default", h.fingerprintProfile("default"), task.RepoURL, task.Branch), r.Fingerprint)
	require.True(t, r.BootstrapDone)

	calls := strings.Join(sub.callSnapshot(), ",")
	require.Contains(t, calls, "CreateActor")
	require.Contains(t, calls, "ResumeActor")
	require.Contains(t, calls, "SuspendActor")
	require.NotContains(t, calls, "DeleteActor")
	require.NotContains(t, calls, "RevertActor")

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	require.Contains(t, prompts[0], "--branch main")
	require.Equal(t, expectedTaskPrompt(h.cfg, task), prompts[1])

	require.NotContains(t, string(r.Payload), task.AuthToken)
	require.NotContains(t, string(r.Payload), "AuthToken")
}

// Entity-named actors (chat sessions/issues) map many runs to one actor, so
// two concurrently claimed tasks for the same entity must not run HandleTask
// concurrently: both would stream their turns into one provider session's
// transcript, and one run's SuspendActor/token-clear teardown would clobber
// the other's. The per-actor lock serializes the whole handler body, so the
// second run is not even journaled until the first completes.
func TestHandleTask_SameActorTasksAreSerialized(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()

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
		Substrate:   sub,
		ProviderFor: func(string, string) (provider.Provider, error) { return prov, nil },
		Cfg:         h.cfg,
	})

	chatTask := func(id string) multicaclient.Task {
		return multicaclient.Task{
			RunID: "run-" + id, TaskID: "task-" + id, WorkspaceID: "ws-1",
			AgentID: "agent-1", Kind: "chat", ChatSessionID: "chat-1",
			AuthToken: "mat_supersecret",
		}
	}
	taskA, taskB := chatTask("a"), chatTask("b")

	doneA := make(chan error, 1)
	go func() { doneA <- orch.HandleTask(context.Background(), taskA) }()
	waitForTrace(t, trace, "prompt:first")

	// Start the second run for the same actor while the first streams.
	doneB := make(chan error, 1)
	go func() { doneB <- orch.HandleTask(context.Background(), taskB) }()

	// The second run must not touch the shared actor while the first holds it.
	require.Never(t, func() bool { return len(trace.snapshot()) > 1 },
		100*time.Millisecond, 10*time.Millisecond,
		"the second run must not start while the first holds the actor lock")
	_, err := h.store.Run(context.Background(), taskB.RunID)
	require.Error(t, err, "the second run must not be journaled before the first completes")

	close(gate)
	for _, done := range []chan error{doneA, doneB} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("run did not finish")
		}
	}
	require.Equal(t,
		[]string{"prompt:first", "end:first", "prompt:second", "end:second"},
		trace.snapshot(),
		"the runs must execute strictly one after the other on the shared actor")
}

// The per-actor lock is context-aware: a run whose context expires while it
// waits for another run's turn returns promptly with the wait error instead
// of pinning its concurrency slot until the holder finishes. The holder
// completes normally, and the expired waiter is never journaled (the lock is
// acquired before the run is created).
func TestHandleTask_ActorLockWaitHonorsDeadline(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()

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
		Substrate:   sub,
		ProviderFor: func(string, string) (provider.Provider, error) { return prov, nil },
		Cfg:         h.cfg,
	})

	chatTask := func(id string) multicaclient.Task {
		return multicaclient.Task{
			RunID: "run-" + id, TaskID: "task-" + id, WorkspaceID: "ws-1",
			AgentID: "agent-1", Kind: "chat", ChatSessionID: "chat-1",
			AuthToken: "mat_supersecret",
		}
	}
	taskA, taskB := chatTask("a"), chatTask("b")

	doneA := make(chan error, 1)
	go func() { doneA <- orch.HandleTask(context.Background(), taskA) }()
	waitForTrace(t, trace, "prompt:first")

	// The second run's context expires while it waits for the actor lock.
	doneB := make(chan error, 1)
	bctx, cancelB := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelB()
	go func() { doneB <- orch.HandleTask(bctx, taskB) }()

	select {
	case err := <-doneB:
		require.Error(t, err, "the waiter must fail at its own deadline")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Contains(t, err.Error(), "wait for actor")
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter returned only after the holder finished: the lock is not context-aware")
	}
	require.Less(t, len(trace.snapshot()), 2, "the expired waiter never touched the shared actor")

	close(gate)
	select {
	case err := <-doneA:
		require.NoError(t, err, "the holder completes normally")
	case <-time.After(5 * time.Second):
		t.Fatal("run did not finish")
	}
	_, err := h.store.Run(context.Background(), taskB.RunID)
	require.Error(t, err, "the waiter expired before the run was journaled")
}

func TestEnsureActor_ResumeOnFingerprintMatch(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "sess-existing")
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))

	sub.failOn["CreateActor"] = errors.New("must not create actor")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	sess, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err)
	require.False(t, fresh, "matching fingerprint resumes")
	require.Equal(t, "sess-1", sess.SessionID())

	start, attach := h.prov.counts()
	require.Equal(t, 0, start)
	require.Equal(t, 1, attach)
	require.Equal(t, []string{"sess-existing"}, h.prov.attachIDs)
	require.NotContains(t, sub.callSnapshot(), "CreateActor")

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)
	require.Zero(t, h.prov.sess.promptCount(), "resumed actors are not bootstrapped")
}

func TestEnsureActor_FingerprintMismatch(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.cfg.Profiles["default"]

	// Stale fingerprint forces recreate.
	seedRun(t, h, task, "stale-fingerprint", "")
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	sess, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err)
	require.True(t, fresh)

	require.Equal(t, []string{
		"ActorState", "SuspendActor", "DeleteActor", "CreateActor", "ResumeActor",
	}, sub.callSnapshot())

	// Fresh implies the caller sends the bootstrap clone.
	require.NoError(t, orch.bootstrap(context.Background(), sess, task))
	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1)
	require.Contains(t, prompts[0], "git clone")

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)
}

func TestEnsureActor_AttachFallsBackToStart(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "sess-gone")
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))
	// The session is definitively gone: no retry, immediate fallback to Start.
	h.prov.attachErrs = []error{fmt.Errorf("session no longer exists: %w", provider.ErrSessionGone)}

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	sess, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err)
	require.True(t, fresh, "lost provider session forces a fresh provider session + bootstrap")
	require.Equal(t, "sess-1", sess.SessionID())

	start, attach := h.prov.counts()
	require.Equal(t, 1, attach)
	require.Equal(t, 1, start)
	require.NotContains(t, sub.callSnapshot(), "CreateActor", "actor itself was resumed")

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)
	require.NoError(t, orch.bootstrap(context.Background(), sess, task))
	require.Contains(t, h.prov.sess.promptSnapshot()[0], "git clone")
}

// §4.3: transient attach errors retry with backoff, never silently degrade to a fresh session + re-clone.
func TestEnsureActor_AttachTransientErrorsRetried(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "sess-1")
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))
	h.prov.attachErrs = []error{
		errors.New("router returned HTTP 503"),
		errors.New("router returned HTTP 503"),
	}

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	sess, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err, "transient attach failures must be retried, not fatal")
	require.False(t, fresh, "a successful re-attach keeps the resume branch; no re-clone")

	start, attach := h.prov.counts()
	require.Equal(t, 3, attach, "two failed attempts plus the successful one")
	require.Equal(t, 0, start, "no fresh session may be started while attach retries can still succeed")
	require.Equal(t, "sess-1", sess.SessionID())
}

// TestEnsureActor_StartTransientErrorsRetried pins that a fresh actor's
// server booting slowly (the real OpenCode binary takes seconds to bind its
// port) retries Start with backoff instead of terminally failing the run.
func TestEnsureActor_StartTransientErrorsRetried(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "")
	require.NoError(t, sub.Client.CreateActor(context.Background(), actorName(task), "tmpl-a"))
	h.prov.startErrs = []error{
		errors.New("connection refused"),
		errors.New("connection refused"),
	}

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	sess, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err, "transient start failures must be retried, not fatal")
	require.False(t, fresh, "the existing actor is resumed, not recreated")

	start, attach := h.prov.counts()
	require.Equal(t, 3, start, "two failed attempts plus the successful one")
	require.Equal(t, 0, attach)
	require.Equal(t, "sess-1", sess.SessionID())
}

// A temporarily full worker pool (ResourceExhausted) is waited out, matching the router's resumer.
func TestEnsureActor_ResumeExhaustedRetried(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.actorSettleInterval = time.Millisecond
	orch.attachBackoff = time.Millisecond
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "")
	base.State[actorName(task)] = actorSuspended

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	exhausted := struct {
		mu    sync.Mutex
		fired bool
	}{}
	orig := sub.Client
	sub.Client = resumeOnceExhausted{Client: orig, once: &exhausted}

	_, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err, "a temporarily full pool must be retried, not fatal")
	require.False(t, fresh)
	require.True(t, exhausted.fired, "the exhausted resume must have been attempted once")

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)
}

// Fails the first ResumeActor with ResourceExhausted, then delegates.
type resumeOnceExhausted struct {
	substrate.Client
	once *struct {
		mu    sync.Mutex
		fired bool
	}
}

func (r resumeOnceExhausted) ResumeActor(ctx context.Context, name string) (substrate.ActorState, error) {
	r.once.mu.Lock()
	fired := r.once.fired
	r.once.fired = true
	r.once.mu.Unlock()
	if !fired {
		return substrate.ActorState{}, status.Error(codes.ResourceExhausted, "no worker has room for the actor")
	}
	return r.Client.ResumeActor(ctx, name)
}

func TestEnsureActor_CrashedRevertsAndResumes(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "sess-1")
	base.State[actorName(task)] = "CRASHED"

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	_, fresh, err := orch.ensureActor(context.Background(), &r, task, p, nil)
	require.NoError(t, err)
	require.False(t, fresh)

	require.Equal(t, []string{"ActorState", "RevertActor", "ResumeActor"}, sub.callSnapshot())
	require.NotContains(t, sub.callSnapshot(), "CreateActor")

	st, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "RUNNING", st.State)
}

// A transitional state that never settles times out; no state-changing call may be attempted (settle path: TestHandleTask_TransitionalActorStateSettles).
func TestEnsureActor_UnsettledTransitionalStateTimesOut(t *testing.T) {
	h := newHarness(t, testConfig())
	base := substratetest.New()
	sub := &recSubstrate{Client: base, failOn: map[string]error{}}
	orch := h.orchestrator(sub)
	orch.actorSettleInterval = time.Millisecond
	task := issueTask()
	p := h.fingerprintProfile("default")
	fp := journal.Fingerprint("default", p, task.RepoURL, task.Branch)

	seedRun(t, h, task, fp, "sess-1")
	base.State[actorName(task)] = "SUSPENDING"

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err = orch.ensureActor(ctx, &r, task, p, nil)
	require.Error(t, err, "a transitional state that never settles must time out")
	require.Contains(t, err.Error(), "SUSPENDING")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	for _, call := range sub.callSnapshot() {
		require.NotContains(t, []string{"CreateActor", "ResumeActor", "SuspendActor", "DeleteActor", "RevertActor"}, call,
			"no lifecycle mutation may be attempted while the actor is transitional")
	}
	require.NotEmpty(t, sub.callSnapshot(), "the actor state must be polled while waiting")
}

func TestSubmitTurn_AmbiguousRecovered(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "fp", "")
	require.NoError(t, sub.Client.CreateActor(context.Background(), "multica-issue-issue-1", "tmpl-a"))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	r.ActorName = "multica-issue-issue-1"

	prompt := "do the work"
	h.prov.sess.sendErrs = []error{errors.New("router returned HTTP 503")}
	h.prov.sess.history = []provider.Message{{ID: "m1", Role: "user", Text: prompt}}

	require.NoError(t, orch.submitTurn(context.Background(), &r, h.prov.sess, prompt))

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusStreaming, got.Status)
	require.Nil(t, got.PendingSubmit)
	require.Equal(t, 1, h.prov.sess.promptCount(), "ambiguous submission must never be resent")
}

func TestSubmitTurn_AmbiguousNotFoundExpires(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.submitInterval = time.Millisecond
	orch.submitAttempts = 3
	orch.submitWindow = time.Second

	task := issueTask()
	seedRun(t, h, task, "fp", "")
	require.NoError(t, sub.Client.CreateActor(context.Background(), "multica-issue-issue-1", "tmpl-a"))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	r.ActorName = "multica-issue-issue-1"

	h.prov.sess.sendErrs = []error{errors.New("transport failed")}
	h.prov.sess.history = nil

	err = orch.submitTurn(context.Background(), &r, h.prov.sess, "do the work")
	require.Error(t, err)

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Nil(t, got.PendingSubmit)
	require.Equal(t, 1, h.prov.sess.promptCount())

	posts := h.mc.transcriptSnapshot()
	require.Len(t, posts, 1)
	require.Equal(t, "error", posts[0].msg.Type)
	require.Equal(t, "submission unconfirmed", posts[0].msg.Content)
	require.Equal(t, task.TaskID+":submission-unconfirmed", posts[0].msg.IdempotencyKey)

	st, err := sub.ActorState(context.Background(), "multica-issue-issue-1")
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

func TestSubmitTurn_CommitsPendingBeforeSend(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = "" // one prompt only: the task turn
	task.Branch = ""

	wantPrompt := expectedTaskPrompt(h.cfg, task)
	var seenStatus journal.RunStatus
	var seenPending *journal.PendingSubmit
	var seen bool

	h.prov.sess.onSend = func(text string) {
		if text != wantPrompt {
			return
		}
		r, err := h.store.Run(context.Background(), task.RunID)
		if err != nil {
			return
		}
		seen = true
		seenStatus = r.Status
		seenPending = r.PendingSubmit
	}

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.True(t, seen, "SendPrompt must observe the committed journal")
	require.Equal(t, statusSubmitting, seenStatus)
	require.NotNil(t, seenPending)
	require.Len(t, seenPending.PendingID, 26, "pending id is an encoded ULID")
	require.Equal(t, wantPrompt, seenPending.Text)

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusDone, got.Status)
	require.Nil(t, got.PendingSubmit)
}

func TestHandleTask_PayloadHasNoAuthToken(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.NotContains(t, string(r.Payload), task.AuthToken)
	require.NotContains(t, string(r.Payload), "AuthToken")

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(r.Payload, &decoded))
	require.NotContains(t, decoded, "AuthToken")
}

func TestHandleTask_SecondRunAttachesToPriorSession(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	first := issueTask()
	require.NoError(t, orch.HandleTask(context.Background(), first))

	sub.resetCalls()
	h.prov.sess.resetPrompts()
	startBefore, attachBefore := h.prov.counts()

	second := issueTask()
	second.RunID = "run-2"
	second.TaskID = "task-2"
	require.NoError(t, orch.HandleTask(context.Background(), second))

	start, attach := h.prov.counts()
	require.Equal(t, startBefore, start, "resumed actor must not start a new provider session")
	require.Equal(t, attachBefore+1, attach)
	require.Equal(t, []string{"sess-1"}, h.prov.attachIDs)
	require.NotContains(t, sub.callSnapshot(), "CreateActor")
	require.Contains(t, sub.callSnapshot(), "SuspendActor")

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 1, "resumed actor is not bootstrapped; only the task turn is sent")
	require.Equal(t, expectedTaskPrompt(h.cfg, second), prompts[0])

	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.False(t, r.BootstrapDone)
	require.Equal(t, statusDone, r.Status)
}

// A claim's agent.model must be one this runtime offers (a profile's model).
// Anything else falls back to the profile's model with a prompt notice: the
// egress gateway authorizes by host, so an unchecked model string would run
// arbitrary models on the operator's gateway.
func TestHandleTask_UnlistedAgentModelFallsBackToProfile(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	task.AgentModel = "litellm/not-offered"

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.NotEmpty(t, h.prov.startOpts)
	require.Equal(t, "model-a", h.prov.startOpts[0].Model, "unlisted agent model falls back to the profile's model")
	require.Contains(t, h.prov.sess.promptSnapshot()[0], "not offered by this runtime")
}

// A listed agent.model (a profile's model) is honored as-is.
func TestHandleTask_ListedAgentModelIsUsed(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	second := testConfig()
	second.Profiles["fast"] = config.Profile{ActorTemplate: "tmpl-a", Model: "model-b"}
	orch.ReloadConfig(second)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	task.AgentModel = "model-b"

	require.NoError(t, orch.HandleTask(context.Background(), task))

	require.NotEmpty(t, h.prov.startOpts)
	require.Equal(t, "model-b", h.prov.startOpts[0].Model)
	prompt := h.prov.sess.promptSnapshot()[0]
	require.NotContains(t, prompt, "not offered by this runtime")
}

func TestHandleTask_SecondRunFingerprintMismatch(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	first := issueTask()
	require.NoError(t, orch.HandleTask(context.Background(), first))

	sub.resetCalls()
	h.prov.sess.resetPrompts()

	second := issueTask()
	second.RunID = "run-2"
	second.TaskID = "task-2"
	second.RepoURL = "https://github.com/acme/other.git"
	require.NoError(t, orch.HandleTask(context.Background(), second))

	require.Equal(t, []string{
		"ActorState", "SuspendActor", "DeleteActor", "CreateActor", "ResumeActor", "SuspendActor",
	}, sub.callSnapshot())

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")

	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)
	require.Equal(t, journal.Fingerprint("default", h.fingerprintProfile("default"), second.RepoURL, second.Branch), r.Fingerprint)
}

func TestHandleTask_SecondRunAttachFailureFallsBackToStart(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	first := issueTask()
	require.NoError(t, orch.HandleTask(context.Background(), first))

	sub.resetCalls()
	h.prov.sess.resetPrompts()
	startBefore, attachBefore := h.prov.counts()
	// The session is definitively gone: no retry, immediate fallback to Start.
	h.prov.attachErrs = []error{fmt.Errorf("provider session expired: %w", provider.ErrSessionGone)}

	second := issueTask()
	second.RunID = "run-2"
	second.TaskID = "task-2"
	require.NoError(t, orch.HandleTask(context.Background(), second))

	start, attach := h.prov.counts()
	require.Equal(t, attachBefore+1, attach)
	require.Equal(t, startBefore+1, start)
	require.NotContains(t, sub.callSnapshot(), "CreateActor", "actor itself only needed a resume")

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")

	r, err := h.store.Run(context.Background(), second.RunID)
	require.NoError(t, err)
	require.Equal(t, "sess-1", r.ProviderSessionID)
	require.True(t, r.BootstrapDone)
}

func TestEnsureActor_SquadAlwaysFresh(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	p := h.cfg.Profiles["default"]

	fp := journal.Fingerprint("default", p, "https://github.com/acme/repo.git", "main")
	prior := journal.Run{
		ID:                "run-squad-0",
		TaskID:            "task-squad",
		Kind:              "squad",
		WorkspaceID:       "ws-1",
		AgentID:           "agent-1",
		Profile:           "default",
		Fingerprint:       fp,
		ActorName:         "multica-squad-task-squad",
		ProviderSessionID: "sess-squad-old",
		Payload:           json.RawMessage(`{}`),
		Deadline:          time.Now().UTC().Add(time.Hour),
		Status:            statusStreaming,
	}
	require.NoError(t, h.store.CreateRun(context.Background(), prior))
	require.NoError(t, sub.Client.CreateActor(context.Background(), prior.ActorName, "tmpl-a"))

	task := multicaclient.Task{
		RunID:       "run-squad-1",
		TaskID:      "task-squad",
		WorkspaceID: "ws-1",
		AgentID:     "agent-1",
		Kind:        "squad",
		IssueID:     "issue-squad",
		RepoURL:     "https://github.com/acme/repo.git",
		Branch:      "main",
		AuthToken:   "mat_supersecret",
	}
	// Call 1 drains the bootstrap clone turn; call 2 is the leader turn, whose
	// final message must carry the OUTCOME header the bridge delivers from.
	h.prov.sess.eventScripts = [][]provider.Event{
		{turnEnd("6")},
		{msg("7", "OUTCOME: no_action"), msg("8", "REASON: nothing to do"), turnEnd("9")},
	}
	require.NoError(t, orch.HandleTask(context.Background(), task))

	// Squad actors always recreate, fingerprint notwithstanding.
	require.Equal(t, []string{
		"ActorState", "SuspendActor", "DeleteActor", "CreateActor", "ResumeActor", "SuspendActor",
	}, sub.callSnapshot())

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)
	require.Equal(t, "sess-1", r.ProviderSessionID)
}

func TestActorNameFor(t *testing.T) {
	cases := []struct {
		name string
		task multicaclient.Task
		want string
	}{
		{"issue id", multicaclient.Task{Kind: "issue", IssueID: "issue-9", TaskID: "task-9"}, "multica-issue-issue-9"},
		{"issue fallback", multicaclient.Task{Kind: "issue", TaskID: "task-9"}, "multica-issue-task-9"},
		{"chat session", multicaclient.Task{Kind: "chat", ChatSessionID: "chat-9", TaskID: "task-9"}, "multica-chat-chat-9"},
		{"chat fallback", multicaclient.Task{Kind: "chat", TaskID: "task-9"}, "multica-chat-task-9"},
		{"squad", multicaclient.Task{Kind: "squad", TaskID: "task-9"}, "multica-squad-task-9"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, actorNameFor(tc.task, &journal.Run{TaskID: tc.task.TaskID}))
		})
	}
}

// TestHandleTask_InvalidActorNameFailsFast: an actor name derived from server
// data must be a valid DNS-1123 label before any substrate call. The name is
// also the continuity key, so it is rejected, never silently sanitized.
func TestHandleTask_InvalidActorNameFailsFast(t *testing.T) {
	for _, issueID := range []string{"issue/1", "has spaces", "trailing-"} {
		t.Run(issueID, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecSubstrate()
			orch := h.orchestrator(sub)
			task := issueTask()
			task.IssueID = issueID

			err := orch.HandleTask(context.Background(), task)
			require.Error(t, err)
			require.Contains(t, err.Error(), "invalid actor name")
			require.Empty(t, sub.callSnapshot(), "the claim must fail before any substrate call")
			require.Zero(t, h.prov.sess.promptCount())

			_, rerr := h.store.Run(context.Background(), task.RunID)
			require.Error(t, rerr, "an invalid claim must not be journaled")
		})
	}
}

// Rejected, not truncated or sanitized.
func TestActorNameFor_NameLengthLimit(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.IssueID = strings.Repeat("a", 60)

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid actor name")
	require.Empty(t, sub.callSnapshot())
}

func TestSubmitTurn_WrappedDeadlineIsAmbiguous(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	orch.submitInterval = time.Millisecond
	orch.submitAttempts = 2
	orch.submitWindow = 100 * time.Millisecond

	task := issueTask()
	seedRun(t, h, task, "fp", "")
	require.NoError(t, sub.Client.CreateActor(context.Background(), "multica-issue-issue-1", "tmpl-a"))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	r.ActorName = "multica-issue-issue-1"

	// The provider's own HTTP client wrapped a deadline, but the caller's
	// context is still live: this is ambiguous, not cancellation.
	h.prov.sess.sendErrs = []error{fmt.Errorf("http: %w", context.DeadlineExceeded)}
	h.prov.sess.history = nil

	err = orch.submitTurn(context.Background(), &r, h.prov.sess, "do the work")
	require.Error(t, err)

	got, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
	require.Len(t, h.mc.transcriptSnapshot(), 1, "must take the expiry path, not a bare cancellation return")
	require.Equal(t, 1, h.prov.sess.promptCount())

	st, err := sub.ActorState(context.Background(), "multica-issue-issue-1")
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", st.State)
}

func TestBootstrap_IdempotentAndMarked(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()

	require.NoError(t, orch.HandleTask(context.Background(), task))

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.True(t, r.BootstrapDone)

	prompts := h.prov.sess.promptSnapshot()
	require.Len(t, prompts, 2)
	require.Contains(t, prompts[0], "git clone")
	require.Contains(t, prompts[0], "||")
	require.Contains(t, prompts[0], "fetch origin main")
	require.Contains(t, prompts[0], "checkout main")

	// Bootstrap drain is silent; the durable marker is written only after its terminal event.
	require.Empty(t, h.mc.transcriptSnapshot(), "the clone turn is drained silently")
	require.Equal(t, 2, h.prov.sess.eventCalls, "one bootstrap drain plus one task turn")
	require.Equal(t, "", h.prov.sess.sinceIDs[0], "the bootstrap drain starts at the session baseline")

	// Resend against a populated workspace still succeeds; fresh handle since HandleTask closed the session.
	fresh := &fakeSession{id: "sess-1"}
	require.NoError(t, orch.bootstrap(context.Background(), fresh, task))
	require.Len(t, fresh.promptSnapshot(), 1)
}

func TestBootstrap_CommandWithoutBranch(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	task := issueTask()
	task.Branch = ""
	task.RepoURL = "https://github.com/acme/repo.git"

	require.NoError(t, orch.bootstrap(context.Background(), h.prov.sess, task))
	prompt := h.prov.sess.promptSnapshot()[0]
	require.Contains(t, prompt, "git clone https://github.com/acme/repo.git . || git -C . fetch origin")
	require.NotContains(t, prompt, "--branch")
}

func TestMarkFailed_DoesNotClobberTerminalStatuses(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())
	ctx := context.Background()

	for _, st := range []journal.RunStatus{statusFailed, statusDone, statusCancelled} {
		id := "run-" + string(st)
		require.NoError(t, h.store.CreateRun(ctx, journal.Run{
			ID: id, TaskID: id, Kind: "issue", Profile: "default",
			Payload: json.RawMessage(`{}`), Deadline: time.Now().Add(time.Hour), Status: st,
		}))
		orch.markFailed(ctx, id)
		got, err := h.store.Run(ctx, id)
		require.NoError(t, err)
		require.Equal(t, st, got.Status, "terminal status must be preserved")
	}

	require.NoError(t, h.store.CreateRun(ctx, journal.Run{
		ID: "run-streaming", TaskID: "task-streaming", Kind: "issue", Profile: "default",
		Payload: json.RawMessage(`{}`), Deadline: time.Now().Add(time.Hour), Status: statusStreaming,
	}))
	orch.markFailed(ctx, "run-streaming")
	got, err := h.store.Run(ctx, "run-streaming")
	require.NoError(t, err)
	require.Equal(t, statusFailed, got.Status)
}

func TestSubmitTurn_ULIDFailureHasNoSubmissionSideEffect(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""

	orig := newPendingID
	newPendingID = func() (string, error) { return "", errors.New("entropy unavailable") }
	t.Cleanup(func() { newPendingID = orig })

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "generate pending id")
	require.Zero(t, h.prov.sess.promptCount(), "no prompt may be sent when the pending id cannot be generated")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)
}

// Fails UpdateRun when the callback marks the run done — a journal hiccup after remote completion.
type failOnDoneStore struct {
	journal.Store
	mu       sync.Mutex
	failDone bool
}

func (s *failOnDoneStore) UpdateRun(ctx context.Context, id string, fn func(r *journal.Run) error) error {
	s.mu.Lock()
	fail := s.failDone
	s.mu.Unlock()
	if !fail {
		return s.Store.UpdateRun(ctx, id, fn)
	}
	wrapped := func(r *journal.Run) error {
		if err := fn(r); err != nil {
			return err
		}
		if r.Status == statusDone {
			return errors.New("journal: simulated done-mark failure")
		}
		return nil
	}
	return s.Store.UpdateRun(ctx, id, wrapped)
}

// stateSettleSubstrate records ActorState reads and lets a test flip the
// scripted state after the first read, simulating a transitional actor state
// that settles while the run waits.
type stateSettleSubstrate struct {
	substrate.Client
	onRead func(n int64)
	reads  atomic.Int64
}

func (s *stateSettleSubstrate) ActorState(ctx context.Context, name string) (substrate.ActorState, error) {
	n := s.reads.Add(1)
	st, err := s.Client.ActorState(ctx, name)
	s.onRead(n)
	return st, err
}

// A turn landing inside finalize's async suspend window (SUSPENDING) waits and proceeds.
func TestHandleTask_TransitionalActorStateSettles(t *testing.T) {
	h := newHarness(t, testConfig())

	fakeSub := substratetest.New()
	actor := "multica-chat-chat-1"
	fakeSub.State[actor] = "SUSPENDING"
	sub := &recSubstrate{Client: fakeSub, failOn: map[string]error{}}

	settling := &stateSettleSubstrate{Client: sub, onRead: func(n int64) {
		if n == 1 {
			fakeSub.State[actor] = "SUSPENDED"
		}
	}}

	task := multicaclient.Task{
		RunID:         "run-settle",
		TaskID:        "task-settle",
		RuntimeID:     "rt-1",
		WorkspaceID:   "ws-1",
		AgentID:       "agent-1",
		Kind:          "chat",
		ChatSessionID: "chat-1",
		AuthToken:     "mat_supersecret",
	}

	orch := h.orchestrator(settling)
	orch.actorSettleInterval = time.Millisecond

	require.NoError(t, orch.HandleTask(context.Background(), task))
	require.GreaterOrEqual(t, settling.reads.Load(), int64(2), "the actor must be re-read after waiting to settle")
	require.NotEmpty(t, h.mc.completions, "the run must complete once the actor settles")
}

// Reconcile ignores terminal runs; without the suspend the idle actor burns compute until the TTL reaper.
func TestHandleTask_FailureAfterActorExistsSuspendsIt(t *testing.T) {
	h := newHarness(t, testConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	task := multicaclient.Task{
		RunID:         "run-credsfail",
		TaskID:        "task-credsfail",
		RuntimeID:     "rt-1",
		WorkspaceID:   "ws-1",
		AgentID:       "agent-1",
		Kind:          "chat",
		ChatSessionID: "chat-1",
		AuthToken:     "mat_supersecret",
	}
	h.creds.err = errors.New("injected EnsureSecret failure")

	err := orch.HandleTask(context.Background(), task)
	require.Error(t, err)
	require.Contains(t, err.Error(), "injected EnsureSecret failure")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	require.Equal(t, statusFailed, r.Status)

	state, err := sub.ActorState(context.Background(), actorName(task))
	require.NoError(t, err)
	require.Equal(t, "SUSPENDED", state.State, "a failed run must not leave the actor RUNNING")
}

// No policy delete RPC exists — a policy only dies with its actor — so an empty computed rule set with a live policy must fail loudly.
// A setup-created placeholder Secret (a real row holding
// PlaceholderSecretValue) is "no usable credential": the run must not fail —
// and in 0.1.1 it did, wrapping a nil error — and the host must stay in the
// policy as a pass-through rule so public clones are anonymous, not denied.
func TestEnsureEgressPolicy_PlaceholderGitSecretIsPassThrough(t *testing.T) {
	h := newHarness(t, egressConfig())
	sub := newRecSubstrate()
	orch := h.orchestrator(sub)
	task := issueTask()
	seedRun(t, h, task, "", "")

	r, err := h.store.Run(context.Background(), task.RunID)
	require.NoError(t, err)
	// Exactly what setup provisions: the Secret exists, the value is the
	// placeholder.
	require.NoError(t, h.creds.EnsureSecret(context.Background(),
		"creds", substrate.GitCredentialRef("creds", "default", "github.com").Secret, "token", substrate.PlaceholderSecretValue))
	_, _, err = orch.ensureActor(context.Background(), &r, task, h.cfg.Profiles["default"], nil)
	require.NoError(t, err, "a placeholder git credential must not fail the claim")

	writes := sub.policySnapshot()
	require.Len(t, writes, 1)
	require.Len(t, writes[0].rules, 3)
	for _, rule := range writes[0].rules {
		if rule.Hostnames[0] == "github.com" {
			require.Empty(t, rule.CredentialURI, "the host stays reachable without credential injection")
			require.Empty(t, rule.Header)
		}
	}
}

func TestEnsureEgressPolicy_EmptyRulesWithExistingPolicyFailsLoudly(t *testing.T) {
	h := newHarness(t, testConfig())
	fakeSub := substratetest.New()
	actor := "multica-chat-chat-1"
	fakeSub.Policies[actor] = []substrate.EgressRule{{Hostnames: []string{"old.example"}, Header: "Authorization", CredentialURI: "ate-secret://k8s.io/default/creds/old/token"}}

	// No Multica URL, no git hosts, no model provider: computed rule set is empty.
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   fakeSub,
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
	p := config.Profile{ActorTemplate: "tmpl-a", Model: "m", NetworkProfile: config.NetworkProfileLocked}

	err := orch.ensureEgressPolicy(context.Background(), actor, "default", p, "", nil, nil)
	require.Error(t, err, "a live policy with an empty intended rule set must fail loudly, not silently run over-broad")
	require.Contains(t, err.Error(), "egress policy")
}

// No live policy: an empty rule set is deny-all by absence, not an error.
func TestEnsureEgressPolicy_EmptyRulesWithoutPolicyIsDenyAll(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := New(Deps{
		Store:       h.store,
		Multica:     h.mc,
		Substrate:   substratetest.New(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})
	p := config.Profile{ActorTemplate: "tmpl-a", Model: "m"}

	require.NoError(t, orch.ensureEgressPolicy(context.Background(), "multica-chat-chat-1", "default", p, "", nil, nil))
}

// TestClaimLoop_CompletedTaskIsNeverFailedAfterDoneMarkFails pins the
// at-most-once completion boundary: once CompleteTask has succeeded, the
// remote outcome is authoritative, so a failing done-mark journal write must
// never cascade into a FailTask for a task Multica has already completed.
func TestClaimLoop_CompletedTaskIsNeverFailedAfterDoneMarkFails(t *testing.T) {
	h := newHarness(t, testConfig())
	store := &failOnDoneStore{Store: h.store, failDone: true}

	task := multicaclient.Task{
		RunID:         "run-complete",
		TaskID:        "task-complete",
		RuntimeID:     "rt-1",
		WorkspaceID:   "ws-1",
		AgentID:       "agent-1",
		Kind:          "chat",
		ChatSessionID: "chat-1",
		AuthToken:     "mat_supersecret",
	}
	h.mc.claimQueue = []multicaclient.Task{task}

	orch := New(Deps{
		Store:       store,
		Multica:     h.mc,
		Substrate:   newRecSubstrate(),
		Credentials: h.creds,
		ProviderFor: func(string, string) (provider.Provider, error) { return h.prov, nil },
		Cfg:         h.cfg,
	})

	require.NoError(t, orch.ClaimLoop(context.Background()))

	require.NotEmpty(t, h.mc.completions, "the task must have been completed")
	require.Empty(t, h.mc.failedSnapshot(),
		"a completed task must never also be failed (at-most-once violation)")
}

// Deadline expiry must still tear down (journal mark, suspend, FailTask) on a detached context — on the expired context every step silently failed.
func TestClaimLoop_RunDeadlineExpiryStillTearsDown(t *testing.T) {
	h := newHarness(t, testConfig())
	h.cfg.Substrate.RunDeadline = 250 * time.Millisecond

	// Stalled stream so the deadline fires inside streamLoop.
	sess := &fakeSession{id: "sess-1"}
	stalled := make(chan provider.Event)
	sess.eventsCh = stalled
	defer close(stalled)
	h.prov = &fakeProvider{sess: sess}

	sub := newRecSubstrate()
	orch := h.orchestrator(sub)

	task := multicaclient.Task{
		RunID:         "run-deadline",
		TaskID:        "task-deadline",
		RuntimeID:     "rt-1",
		WorkspaceID:   "ws-1",
		AgentID:       "agent-1",
		Kind:          "chat",
		ChatSessionID: "chat-1",
		AuthToken:     "mat_supersecret",
	}
	h.mc.claimQueue = []multicaclient.Task{task}

	require.NoError(t, orch.ClaimLoop(context.Background()))

	require.Eventually(t, func() bool {
		r, err := h.store.Run(context.Background(), task.RunID)
		return err == nil && r.Status == statusFailed
	}, 5*time.Second, 10*time.Millisecond, "run must be journaled as failed")

	// Suspend and FailTask must run on a live context; calls on the expired one cannot succeed.
	require.NoError(t, sub.suspendCtxErr(0), "SuspendActor must run on a live (detached) context")
	require.NoError(t, h.mc.failCtxErr(0), "FailTask must run on a live (detached context)")
	require.Len(t, h.mc.failedSnapshot(), 1)

	require.Eventually(t, func() bool {
		state, err := sub.ActorState(context.Background(), actorName(task))
		return err == nil && state.State == "SUSPENDED"
	}, 5*time.Second, 10*time.Millisecond, "actor must end suspended")
	require.True(t, h.prov.sess.isClosed(), "session must be closed")
}

// Actor names become Kubernetes object names (lowercase-only labels), and the
// lowercased task-token Secret name must never fold two distinct entities onto
// one Secret — so anything but a lowercase RFC-1123 label is bad server data,
// rejected before any durable write.
func TestValidateActorName(t *testing.T) {
	for _, ok := range []string{
		"multica-issue-1",
		"multica-chat-01j8gex7qh",
		"a",
		strings.Repeat("a", 63),
	} {
		require.NoError(t, validateActorName(ok), ok)
	}
	for _, bad := range []string{
		"",
		strings.Repeat("a", 64),
		"-leading",
		"trailing-",
		"under_score",
		"dot.name",
		// Uppercase is rejected, not folded: two entities differing only by
		// case must not share an actor or a lowercased Secret name.
		"Multica-Issue-1",
		"multica-issue-01JABC",
	} {
		require.Error(t, validateActorName(bad), bad)
	}
}

// The bootstrap clone interpolates the repo URL into a shell command, and the
// runtime's egress is https-only by construction: anything but an https URL
// is bad server data, rejected before any durable write.
func TestValidateRepoURL(t *testing.T) {
	for _, ok := range []string{
		"", // repo-less tasks (chat/squad) never clone
		"https://github.com/acme/repo.git",
		"https://example.com/acme/repo",
	} {
		require.NoError(t, validateRepoURL(ok), ok)
	}
	for _, bad := range []string{
		"git@github.com:acme/repo.git",
		"ssh://git@github.com/acme/repo.git",
		"http://github.com/acme/repo.git",
		"github.com/acme/repo.git", // scheme-less: the design rejects guesses
		"not a url",
	} {
		require.Error(t, validateRepoURL(bad), bad)
	}
}

// TestHandleTask_InvalidRepoURLFailsFast: a repository URL that cannot be
// cloned over https fails the claim before any substrate call or journal
// write, exactly like an invalid actor name.
func TestHandleTask_InvalidRepoURLFailsFast(t *testing.T) {
	for _, repoURL := range []string{"git@github.com:acme/repo.git", "http://github.com/acme/repo.git"} {
		t.Run(repoURL, func(t *testing.T) {
			h := newHarness(t, testConfig())
			sub := newRecSubstrate()
			orch := h.orchestrator(sub)
			task := issueTask()
			task.RepoURL = repoURL

			err := orch.HandleTask(context.Background(), task)
			require.Error(t, err)
			require.Contains(t, err.Error(), "not a valid https URL")
			require.Empty(t, sub.callSnapshot(), "the claim must fail before any substrate call")
			require.Zero(t, h.prov.sess.promptCount())

			_, rerr := h.store.Run(context.Background(), task.RunID)
			require.Error(t, rerr, "an invalid claim must not be journaled")
		})
	}
}
