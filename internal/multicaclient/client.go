package multicaclient

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/gorilla/websocket"

	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/loopback"
	"github.com/fayusohenson/multica-ax/internal/version"
)

const (
	maxResponseBytes = 8 << 20
	// maxDrainBytes bounds how much of an unread body is discarded before
	// Close; closing an unread body drops the keep-alive connection.
	maxDrainBytes = 1 << 20
)

// heartbeatTimeout bounds each runtime's heartbeat, well under
// HeartbeatInterval, so one stalled call cannot delay the others past the
// server's stale threshold.
var heartbeatTimeout = 10 * time.Second

// maxConcurrentHeartbeats bounds the heartbeats in flight per tick.
const maxConcurrentHeartbeats = 8

// clientCapabilities are sent as X-Client-Capabilities on every request: the
// claim shapes (coalesced comments, skill refs, quick-create source context,
// doc discussions, joined wakeups) the bridge understands.
const clientCapabilities = "coalesced-comments-v1,skill-bundles-v1,source_context_quick_create_v1,doc-comment-v1,joined-wakeups-v1"

type api struct {
	base     string
	token    string
	wsID     string
	hc       *http.Client
	wsDialer *websocket.Dialer
}

type client struct {
	*api

	// runtimes is sorted by profile then harness and never empty.
	runtimes []RegisteredRuntime

	// wake carries task_available hints to ClaimLoop; wakeUp reports
	// whether the wake socket is connected.
	wake   chan struct{}
	wakeUp atomic.Bool
}

// newHTTPClient returns a client that bounds every transport phase but sets
// no Client.Timeout, which would kill the long-poll claim;
// ResponseHeaderTimeout exceeds the server's claim hold.
func newHTTPClient() *http.Client {
	t := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 2 * time.Minute,
		IdleConnTimeout:       90 * time.Second,
	}
	return &http.Client{Transport: t, CheckRedirect: checkRedirect}
}

// checkRedirect applies the download URL guard to every redirect, so a
// presigned https URL cannot redirect to plain http elsewhere.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("multica: too many redirects")
	}
	if !loopback.AllowedURL(req.URL) {
		return errors.New("multica: insecure redirect")
	}
	return nil
}

// Settings are the Multica server, the bridge's MULTICA_TOKEN and its
// workspace.
type Settings struct {
	ServerURL   string
	Token       string
	WorkspaceID string
}

// New returns the API for s; a nil hc selects a client with transport
// timeouts and the redirect guard.
func New(s Settings, hc *http.Client) API {
	if hc == nil {
		hc = newHTTPClient()
	}
	return &api{
		base:     strings.TrimRight(s.ServerURL, "/"),
		token:    s.Token,
		wsID:     s.WorkspaceID,
		hc:       hc,
		wsDialer: newWakeDialer(),
	}
}

// APIError is a non-2xx response. It carries the method, path and status but
// never the body or absolute URL.
type APIError struct {
	Status int
	Method string
	Path   string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("multica: %s %s returned HTTP %d", e.Method, e.Path, e.Status)
}

func apiStatus(err error) int {
	if ae, ok := errors.AsType[*APIError](err); ok {
		return ae.Status
	}
	return 0
}

// IsNotFound reports whether err is an HTTP 404.
func IsNotFound(err error) bool {
	return apiStatus(err) == http.StatusNotFound
}

// IsConflict reports whether err is an HTTP 409.
func IsConflict(err error) bool {
	return apiStatus(err) == http.StatusConflict
}

// IsAccessLost reports whether err is an HTTP 401, 403 or 404: the runtime's
// credential or task is gone.
func IsAccessLost(err error) bool {
	switch apiStatus(err) {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return true
	}
	return false
}

// setAuth sets the bearer token and workspace headers every authenticated
// call carries.
func (c *api) setAuth(h http.Header, token string) {
	h.Set("Authorization", "Bearer "+token)
	if c.wsID != "" {
		h.Set("X-Workspace-ID", c.wsID)
	}
}

// newRequest builds an API request authenticated with token, or with the
// bridge's MULTICA_TOKEN when token is empty.
func (c *api) newRequest(ctx context.Context, method, path, token string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, errors.New("multica: build request failed")
	}
	c.setAuth(req.Header, cmp.Or(token, c.token))
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Client-Capabilities", clientCapabilities)
	return req, nil
}

// send performs req and maps failures to errors that omit the URL and body:
// ctx.Err(), or transportErr wrapping the cause for transport failures,
// *APIError (reporting path) for non-2xx. The caller must drainClose the body
// on success.
func (c *api) send(req *http.Request, path, transportErr string) (*http.Response, error) {
	resp, err := c.hc.Do(req)
	if err != nil {
		if ctxErr := req.Context().Err(); ctxErr != nil {
			return nil, ctxErr
		}
		// The *url.Error wrapper names the URL, which may carry a signed
		// download token; its cause (dial, TLS, timeout) does not.
		if uerr, ok := errors.AsType[*url.Error](err); ok {
			err = uerr.Err
		}
		return nil, fmt.Errorf("%s: %w", transportErr, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		drainClose(resp.Body)
		return nil, &APIError{Status: resp.StatusCode, Method: req.Method, Path: path}
	}
	return resp, nil
}

func drainClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	_ = body.Close()
}

// do sends a JSON request and decodes the response into out when non-nil.
func (c *api) do(ctx context.Context, method, path, token string, body, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := c.newRequest(ctx, method, path, token, r)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.send(req, path, "multica: transport failed")
	if err != nil {
		return err
	}
	defer drainClose(resp.Body)
	if out != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(out); err != nil {
			return errors.New("multica: invalid response")
		}
	}
	return nil
}

// taskDo calls the daemon task surface with the bridge's MULTICA_TOKEN.
func (c *client) taskDo(ctx context.Context, task Task, suffix string, body any) error {
	return c.do(ctx, http.MethodPost, "/api/daemon/tasks/"+url.PathEscape(task.TaskID)+suffix, "", body, nil)
}

// taskScopedDo calls with the task token and refuses to fall back to
// MULTICA_TOKEN.
func (c *client) taskScopedDo(ctx context.Context, task Task, method, path string, body, out any) error {
	if task.AuthToken == "" {
		return ErrTaskCredentialRequired
	}
	return c.do(ctx, method, path, task.AuthToken, body, out)
}

func issuePath(task Task) string {
	return "/api/issues/" + url.PathEscape(task.IssueID)
}

// Register registers each profile as one Multica host. Multica keys runtime
// rows on (workspace, daemon, provider), so responses match by provider.
func (c *api) Register(ctx context.Context, hosts []identity.Host) (Client, error) {
	if len(hosts) == 0 {
		return nil, errors.New("multica: no hosts to register")
	}
	var out []RegisteredRuntime
	for _, p := range hosts {
		ids, err := c.register(ctx, p)
		if err != nil {
			return nil, fmt.Errorf("multica: register runtimes of profile %q: %w", p.Profile, err)
		}
		for _, rt := range p.Runtimes {
			out = append(out, RegisteredRuntime{ID: ids[rt.Provider], Profile: p.Profile, Harness: rt.Harness, Provider: rt.Provider})
		}
	}
	return &client{api: c, runtimes: out, wake: make(chan struct{}, 1)}, nil
}

func (c *api) register(ctx context.Context, p identity.Host) (map[string]string, error) {
	if len(p.Runtimes) == 0 {
		return nil, errors.New("no runtimes to register")
	}
	runtimes := make([]map[string]string, 0, len(p.Runtimes))
	for _, rt := range p.Runtimes {
		runtimes = append(runtimes, map[string]string{
			"name":         rt.Name,
			"type":         rt.Provider,
			"status":       "online",
			"runtime_mode": "cloud",
		})
	}
	body := map[string]any{
		"workspace_id": c.wsID,
		"daemon_id":    p.DaemonID,
		"device_name":  p.DeviceName,
		// The actors' bundled CLI runs the agent's multica commands, so it is
		// the cli_version Multica's feature gates must see.
		"cli_version": version.MulticaCLI,
		"runtimes":    runtimes,
	}
	var out struct {
		Runtimes []struct {
			ID       string `json:"id"`
			Provider string `json:"provider"`
		} `json:"runtimes"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/daemon/register", "", body, &out); err != nil {
		return nil, err
	}
	ids := make(map[string]string, len(out.Runtimes))
	for _, rt := range out.Runtimes {
		ids[rt.Provider] = rt.ID
	}
	for _, rt := range p.Runtimes {
		if ids[rt.Provider] == "" {
			return nil, fmt.Errorf("invalid runtime registration response: no %s runtime", rt.Provider)
		}
	}
	return ids, nil
}

// claim performs one claim poll for runtimeID. It returns (nil, nil) for an
// empty poll and the parsed task alongside an errClaimRejected error.
func (c *client) claim(ctx context.Context, runtimeID string) (*Task, error) {
	var raw json.RawMessage
	if err := c.do(ctx, http.MethodPost, "/api/daemon/runtimes/"+url.PathEscape(runtimeID)+"/tasks/claim", "", map[string]any{}, &raw); err != nil {
		return nil, err
	}
	t, err := parseClaim(raw)
	if errors.Is(err, errClaimRejected) {
		return &t, err
	}
	if err != nil {
		return nil, err
	}
	if t.TaskID == "" {
		return nil, nil
	}
	// Profile resolution keys on the claim's runtime.
	if t.RuntimeID == "" {
		t.RuntimeID = runtimeID
	}
	return &t, c.validateClaimIdentity(t)
}

// validateClaimIdentity rejects a task routed to another runtime or workspace.
func (c *client) validateClaimIdentity(t Task) error {
	if t.RuntimeID != "" && !slices.ContainsFunc(c.runtimes, func(r RegisteredRuntime) bool { return r.ID == t.RuntimeID }) {
		return fmt.Errorf("%w: runtime mismatch", errClaimRejected)
	}
	if t.WorkspaceID != "" && c.wsID != "" && t.WorkspaceID != c.wsID {
		return fmt.Errorf("%w: workspace mismatch", errClaimRejected)
	}
	return nil
}

// ClaimLoop polls each registered runtime once per round, taking a slot
// before every poll so no task is claimed without capacity. It backs off
// exponentially only on rounds whose claims all failed or came back empty;
// a round with a claimed task polls again at once. Claimed tasks are prepared
// and started in their own goroutines so one slow prepare blocks no runtime.
func (c *client) ClaimLoop(ctx context.Context, hooks ClaimHooks) error {
	var wg sync.WaitGroup
	loopCtx, cancel := context.WithCancel(ctx)
	// Cancel first so a blocked Acquire returns, then wait for the handlers.
	defer wg.Wait()
	defer cancel()
	fatal := make(chan error, 1)
	stopped := func(cause error) error {
		select {
		case err := <-fatal:
			return err
		default:
			if cause != nil && ctx.Err() == nil {
				return cause
			}
			return ctx.Err()
		}
	}
	errBackoff := claimBackoff
	for {
		var claimed, rejected, failed bool
		for _, rt := range c.runtimes {
			if loopCtx.Err() != nil {
				return stopped(nil)
			}
			release := func() {}
			if hooks.Acquire != nil {
				var err error
				if release, err = hooks.Acquire(loopCtx); err != nil {
					return stopped(err)
				}
			}
			task, err := c.claim(loopCtx, rt.ID)
			switch {
			case errors.Is(err, errClaimRejected):
				release()
				// Fail it so it is not stranded in dispatched.
				if task.TaskID != "" {
					fctx, fcancel := context.WithTimeout(context.WithoutCancel(loopCtx), handBackTimeout)
					c.failTask(fctx, *task, err.Error())
					fcancel()
				}
				rejected = true
			case err != nil:
				release()
				// A 404 means the runtime row was deleted; exiting lets the
				// restart register every runtime again.
				if IsAccessLost(err) {
					return fmt.Errorf("claim for runtime %s (profile %s): %w", rt.ID, rt.Profile, err)
				}
				failed = true
			case task != nil:
				claimed = true
				wg.Go(func() {
					if err := c.runTask(ctx, loopCtx, *task, hooks, release); err != nil {
						select {
						case fatal <- err:
						default:
						}
						cancel()
					}
				})
			default:
				release()
			}
		}
		wait, sleep := pollInterval, c.waitPoll
		switch {
		case claimed:
			errBackoff = claimBackoff
			continue
		case failed:
			wait, sleep = errBackoff, sleepCtx
			errBackoff = min(errBackoff*2, maxBackoff)
		case rejected:
			// More claims may be queued, so skip the wake socket's stretched poll.
			sleep = sleepCtx
			errBackoff = claimBackoff
		default:
			errBackoff = claimBackoff
		}
		if !sleep(loopCtx, wait) {
			return stopped(nil)
		}
	}
}

// prepareLeaseRefresh is how often a preparing task extends its lease.
var prepareLeaseRefresh = 15 * time.Second

// handBackTimeout bounds handing a never-started claim back during shutdown.
const handBackTimeout = 10 * time.Second

// runTask prepares, acknowledges and runs a claimed task, handing release to
// the handler once it starts. Prepare and the start use loopCtx so a loop
// shutdown never leaves a claim dispatched; ctx is what the started run sees.
// It returns an error only when runtime access is lost.
func (c *client) runTask(ctx, loopCtx context.Context, task Task, hooks ClaimHooks, release func()) error {
	if hooks.Prepare != nil {
		stop := c.keepPrepareLease(loopCtx, task)
		hooks.Prepare(loopCtx, &task)
		stop()
	}
	if loopCtx.Err() != nil {
		c.handBack(loopCtx, task)
		release()
		return nil
	}
	if err := c.StartTask(loopCtx, &task); err != nil {
		release()
		switch {
		case IsNotFound(err), IsConflict(err):
			// The task is already gone, or another claim of it won.
		case IsAccessLost(err):
			return err
		case loopCtx.Err() != nil:
			// The start may or may not have landed; either way this process will not run it.
			c.handBack(loopCtx, task)
		default:
			c.failTask(loopCtx, task, "start task: "+err.Error())
		}
		return nil
	}
	if ctx.Err() != nil {
		// Cancelling an acknowledged task upstream is a no-op, so fail it for requeue instead.
		c.handBack(ctx, task)
		release()
		return nil
	}
	hooks.Handle(ctx, task, release)
	return nil
}

// handBack fails a never-started claim as runtime_offline, which the server
// requeues only within the task's attempt budget and not for autopilot runs, as the stock daemon does for a claim it cannot run
// (server/internal/daemon/daemon.go, "runtime went offline before the run started").
func (c *client) handBack(ctx context.Context, task Task) {
	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handBackTimeout)
	defer cancel()
	body := map[string]any{
		"error":          "runtime went offline before the run started",
		"failure_reason": "runtime_offline",
	}
	if err := c.taskDo(hctx, task, "/fail", body); err != nil {
		slog.Warn("multica hand back claim failed", "task", task.TaskID, "error", err)
	}
}

// keepPrepareLease extends the prepare lease of a task with skill refs until
// the returned stop is called; a long download would otherwise let the server
// requeue the dispatched task.
func (c *client) keepPrepareLease(ctx context.Context, task Task) (stop func()) {
	if len(task.AgentSkillRefs) == 0 {
		return func() {}
	}
	lctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	path := fmt.Sprintf("/api/daemon/runtimes/%s/tasks/%s/prepare-lease",
		url.PathEscape(task.RuntimeID), url.PathEscape(task.TaskID))
	go func() {
		defer close(done)
		tick := time.NewTicker(prepareLeaseRefresh)
		defer tick.Stop()
		for {
			select {
			case <-lctx.Done():
				return
			case <-tick.C:
				rctx, rcancel := context.WithTimeout(lctx, 10*time.Second)
				if err := c.do(rctx, http.MethodPost, path, "", map[string]any{}, nil); err != nil {
					slog.Warn("multica extend prepare lease failed", "task", task.TaskID, "error", err)
				}
				rcancel()
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (c *client) failTask(ctx context.Context, task Task, errMsg string) {
	if err := c.FailTask(ctx, task, errMsg); err != nil {
		slog.Warn("multica fail task report failed", "task", task.TaskID, "error", err)
	}
}

// sleepCtx waits for d and reports false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// StartTask echoes the claim's runtime and dispatch time when it has one,
// which makes the start replay-safe and a stale claim a 409. Issue and chat
// runs offer the supplement capability; only the response commits it.
func (c *client) StartTask(ctx context.Context, task *Task) error {
	body := map[string]any{}
	if task.DispatchedAt != "" {
		body["runtime_id"] = task.RuntimeID
		body["dispatched_at"] = task.DispatchedAt
	}
	if task.Kind == KindIssue || task.Kind == KindChat {
		body["capabilities"] = []string{supplementCapability}
	}
	var out struct {
		SupplementCapability string `json:"supplement_capability"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/daemon/tasks/"+url.PathEscape(task.TaskID)+"/start", "", body, &out); err != nil {
		return err
	}
	task.SupplementCapable = out.SupplementCapability == supplementCapability
	return nil
}

// TaskStatus returns the task's status; a deleted task surfaces as a 404
// APIError.
func (c *client) TaskStatus(ctx context.Context, taskID string) (string, error) {
	var out struct {
		Status string `json:"status"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/daemon/tasks/"+url.PathEscape(taskID)+"/status", "", nil, &out); err != nil {
		return "", err
	}
	return out.Status, nil
}

func (c *client) PostTranscript(ctx context.Context, task Task, msg TranscriptMessage) error {
	wire := map[string]any{
		"type":            msg.Type,
		"seq":             msg.Seq,
		"idempotency_key": msg.IdempotencyKey,
	}
	for key, value := range map[string]string{"content": msg.Content, "tool": msg.Tool, "call_id": msg.CallID, "output": msg.Output} {
		if value != "" {
			wire[key] = value
		}
	}
	if msg.Input != nil {
		wire["input"] = msg.Input
	}
	if !msg.CreatedAt.IsZero() {
		// Nanosecond precision keeps same-second messages in order.
		wire["created_at"] = msg.CreatedAt.UTC().Format(time.RFC3339Nano)
	}
	return c.taskDo(ctx, task, "/messages", map[string]any{"messages": []map[string]any{wire}})
}

// CompleteTask always sends session_id: the server overwrites the task's
// session with it, so an empty one clears the resume pointer.
func (c *client) CompleteTask(ctx context.Context, task Task, output string) error {
	return c.taskDo(ctx, task, "/complete", map[string]any{"output": output, "session_id": task.SessionID})
}

func (c *client) FailTask(ctx context.Context, task Task, errMsg string) error {
	// No failure_reason: upstream classifies the error text only when the
	// reason is empty, and that reason drives its auto-retry.
	body := map[string]any{"error": errMsg}
	if task.SessionID != "" {
		body["session_id"] = task.SessionID
	}
	return c.taskDo(ctx, task, "/fail", body)
}

func (c *client) PinTaskSession(ctx context.Context, task Task) error {
	if task.SessionID == "" {
		return nil
	}
	return c.taskDo(ctx, task, "/session", map[string]any{"session_id": task.SessionID})
}

func (c *client) CancelAck(ctx context.Context, task Task) error {
	return c.taskDo(ctx, task, "/cancel-ack", map[string]any{})
}

func (c *client) PostComment(ctx context.Context, task Task, body string) ([]TriggerOutcome, error) {
	req := map[string]any{"content": body, "type": "comment"}
	if task.TriggerCommentID != "" {
		req["parent_id"] = task.TriggerCommentID
	}
	var out struct {
		TriggerOutcomes []struct {
			TargetType string `json:"target_type"`
			TargetID   string `json:"target_id"`
			Status     string `json:"status"`
			ReasonCode string `json:"reason_code"`
		} `json:"trigger_outcomes"`
	}
	if err := c.taskScopedDo(ctx, task, http.MethodPost, issuePath(task)+"/comments", req, &out); err != nil {
		return nil, err
	}
	res := make([]TriggerOutcome, 0, len(out.TriggerOutcomes))
	for _, o := range out.TriggerOutcomes {
		res = append(res, TriggerOutcome(o))
	}
	return res, nil
}

func (c *client) RecordSquadEvaluation(ctx context.Context, task Task, eval Evaluation) error {
	return c.taskScopedDo(ctx, task, http.MethodPost, issuePath(task)+"/squad-evaluated",
		map[string]string{"outcome": eval.Outcome, "reason": eval.Reason}, nil)
}

func (c *client) SetIssueStatus(ctx context.Context, task Task, status, revisionMarker string) error {
	rev, err := parseRevision(revisionMarker)
	if err != nil {
		return err
	}
	body := map[string]any{"status": status, "expected_revision": rev}
	return c.taskScopedDo(ctx, task, http.MethodPut, issuePath(task), body, nil)
}

func (c *client) HydrateIssue(ctx context.Context, task Task) (Task, error) {
	var iss struct {
		Title       string               `json:"title"`
		Status      string               `json:"status"`
		Revision    int64                `json:"revision"`
		Attachments []attachmentResponse `json:"attachments"`
	}
	if err := c.taskScopedDo(ctx, task, http.MethodGet, issuePath(task), nil, &iss); err != nil {
		return task, err
	}
	if iss.Revision > 0 {
		task.IssueRevision = strconv.FormatInt(iss.Revision, 10)
	}
	if iss.Title != "" {
		task.IssueTitle = iss.Title
	}
	if iss.Status != "" {
		task.IssueStatus = iss.Status
	}
	task.Attachments = make([]AttachmentRef, 0, len(iss.Attachments))
	for _, a := range iss.Attachments {
		task.Attachments = append(task.Attachments, a.ref())
	}
	return task, nil
}

type attachmentResponse struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	SizeBytes   int64  `json:"size_bytes"`
	DownloadURL string `json:"download_url"`
}

func (a attachmentResponse) ref() AttachmentRef {
	return AttachmentRef{
		ID:          a.ID,
		Filename:    a.Filename,
		ContentType: a.ContentType,
		SizeBytes:   a.SizeBytes,
		DownloadURL: a.DownloadURL,
	}
}

func (c *client) GetAttachment(ctx context.Context, task Task, id string) (AttachmentRef, error) {
	var out attachmentResponse
	if err := c.taskScopedDo(ctx, task, http.MethodGet, "/api/attachments/"+url.PathEscape(id), nil, &out); err != nil {
		return AttachmentRef{}, err
	}
	return out.ref(), nil
}

// FetchAttachment rejects a declared size above the cap before downloading;
// the body is capped regardless.
func (c *client) FetchAttachment(ctx context.Context, task Task, ref AttachmentRef) ([]byte, error) {
	if task.AuthToken == "" {
		return nil, ErrTaskCredentialRequired
	}
	if ref.DownloadURL == "" {
		return nil, errors.New("multica: attachment has no download URL")
	}
	if ref.SizeBytes > maxAttachmentBytes {
		return nil, ErrAttachmentOversize
	}
	return c.download(ctx, task.AuthToken, ref)
}

// download fetches attachment bytes. A site-relative URL is served by this API
// and carries the credential; an absolute URL is presigned and must be https,
// or http to loopback.
func (c *client) download(ctx context.Context, token string, ref AttachmentRef) ([]byte, error) {
	target := ref.DownloadURL
	relative := strings.HasPrefix(target, "/") && !strings.HasPrefix(target, "//")
	if relative {
		target = c.base + target
	} else {
		u, err := url.Parse(target)
		if err != nil {
			return nil, errors.New("multica: invalid download URL")
		}
		if !loopback.AllowedURL(u) {
			return nil, errors.New("multica: insecure download URL")
		}
	}

	ctx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, errors.New("multica: invalid download URL")
	}
	if relative {
		c.setAuth(req.Header, token)
	}
	// The error reports the attachment path, never the (presigned) URL.
	resp, err := c.send(req, "/api/attachments/"+ref.ID, "multica: download transport failed")
	if err != nil {
		return nil, err
	}
	defer drainClose(resp.Body)

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAttachmentBytes+1))
	if err != nil {
		return nil, errors.New("multica: attachment read failed")
	}
	if len(data) > maxAttachmentBytes {
		return nil, ErrAttachmentOversize
	}
	return data, nil
}

// HeartbeatAck is the subset of the heartbeat response the runtime acts on.
type HeartbeatAck struct {
	// PendingModelList is a model-catalog request to answer via
	// ReportModelList; the server times it out 30s after creation.
	PendingModelList *struct {
		ID string `json:"id"`
	} `json:"pending_model_list"`
}

// RuntimeHeartbeat is one runtime's heartbeat result; Err is a 404 APIError
// once the server deleted that runtime.
type RuntimeHeartbeat struct {
	RuntimeID string
	Ack       HeartbeatAck
	Err       error
}

func (c *client) Heartbeat(ctx context.Context) []RuntimeHeartbeat {
	beats := make([]RuntimeHeartbeat, len(c.runtimes))
	sem := make(chan struct{}, maxConcurrentHeartbeats)
	var wg sync.WaitGroup
	for i, rt := range c.runtimes {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			hctx, cancel := context.WithTimeout(ctx, heartbeatTimeout)
			defer cancel()
			b := &beats[i]
			b.RuntimeID = rt.ID
			b.Err = c.do(hctx, http.MethodPost, "/api/daemon/heartbeat", "", map[string]any{"runtime_id": rt.ID}, &b.Ack)
		})
	}
	wg.Wait()
	return beats
}

// Deregister marks the runtimes offline right away instead of after the
// server's heartbeat timeout.
func (c *client) Deregister(ctx context.Context) error {
	return c.do(ctx, http.MethodPost, "/api/daemon/deregister", "", map[string]any{"runtime_ids": c.runtimeIDs()}, nil)
}

func (c *client) Runtimes() []RegisteredRuntime { return slices.Clone(c.runtimes) }

func (c *client) runtimeIDs() []string {
	ids := make([]string, len(c.runtimes))
	for i, rt := range c.runtimes {
		ids[i] = rt.ID
	}
	return ids
}

func (c *api) WorkspaceReadable(ctx context.Context) error {
	return c.do(ctx, http.MethodGet, "/api/working-agents", "", nil, nil)
}

func (c *client) UploadAttachment(ctx context.Context, task Task, name string, data []byte) (string, error) {
	if task.AuthToken == "" {
		return "", ErrTaskCredentialRequired
	}
	name = sanitizeUploadName(name)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, err := w.CreateFormFile("file", name)
	if err == nil {
		_, err = part.Write(data)
	}
	if err == nil {
		err = w.WriteField("name", name)
	}
	if err == nil {
		err = w.WriteField("task_id", task.TaskID)
	}
	if err == nil {
		err = w.Close()
	}
	if err != nil {
		return "", errors.New("multica: build upload request failed")
	}

	const path = "/api/upload-file"
	req, err := c.newRequest(ctx, http.MethodPost, path, task.AuthToken, &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", w.FormDataContentType())
	resp, err := c.send(req, path, "multica: upload transport failed")
	if err != nil {
		return "", err
	}
	defer drainClose(resp.Body)
	var out struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&out); err != nil {
		return "", errors.New("multica: invalid upload response")
	}
	if strings.TrimSpace(out.ID) == "" {
		return "", errors.New("multica: upload response missing attachment id")
	}
	return out.ID, nil
}

// sanitizeUploadName strips control characters (notably CR/LF), which would
// break the multipart part header.
func sanitizeUploadName(name string) string {
	name = strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, name))
	if name == "" {
		return "attachment"
	}
	return name
}
