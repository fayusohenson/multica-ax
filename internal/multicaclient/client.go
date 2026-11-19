package multicaclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

// claimBackoff is the base delay between claim attempts after an error; it
// doubles up to maxBackoff. Package var so tests can shrink it.
var claimBackoff = time.Second

// errClaimRejected marks a deterministic claim rejection: the payload was
// malformed (auth_token is not a task token) or its identity disagrees with
// this runtime's registration. It is not a transport or server error, so the
// claim loop must not retry it with backoff — the task was already handed to
// this runtime, and re-polling cannot fix the rejection.
var errClaimRejected = errors.New("multica: claim rejected")

type client struct {
	base  string
	token string
	wsID  string
	name  string
	// provider is the registered runtime identity (config multica.provider,
	// defaulted to Provider). Read-only after New.
	provider string
	hc       *http.Client

	runtimeID string
}

// defaultHTTPClient bounds the transport phases (dial, TLS handshake,
// response headers, idle keep-alives) without a blanket Client.Timeout, which
// would kill the legitimate long-poll claim. The process context is a signal
// context with no deadline, so without these a server that accepts
// connections but never answers would stall register, heartbeat or completion
// forever. ResponseHeaderTimeout is generous enough to exceed the server's
// claim-poll hold.
func defaultHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 2 * time.Minute,
			IdleConnTimeout:       90 * time.Second,
		},
	}
}

// New constructs a daemon-protocol client bound to cfg.Multica.
func New(cfg config.Config, hc *http.Client) Client {
	if hc == nil {
		hc = defaultHTTPClient()
	}
	return &client{
		base:     strings.TrimRight(cfg.Multica.ServerURL, "/"),
		token:    cfg.Multica.Token,
		wsID:     cfg.Multica.WorkspaceID,
		name:     cfg.Multica.BridgeName,
		provider: cfg.Multica.Provider,
		hc:       hc,
	}
}

// APIError is a remote non-2xx response. It carries only the method, path and
// status code, never the body (which may echo credentials or task content) and
// never the absolute URL.
type APIError struct {
	Status int
	Method string
	Path   string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("multica: %s %s returned HTTP %d", e.Method, e.Path, e.Status)
}

// sendRequest sends a prepared request and validates the response status:
// transport errors become ctx.Err() or a transport error, non-2xx becomes
// *APIError (body drained up to drainLimit when positive). The caller owns
// resp.Body on success.
func (c *client) sendRequest(ctx context.Context, req *http.Request, method, path, transportErrText string, drainLimit int64) (*http.Response, error) {
	resp, err := c.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New(transportErrText)
	}
	if drainLimit > 0 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainLimit))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Drain a bounded amount before closing so the transport can reuse
		// the keep-alive connection; closing an unread body drops it and
		// every failed call then pays a fresh TCP+TLS handshake.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		return nil, &APIError{Status: resp.StatusCode, Method: method, Path: path}
	}
	return resp, nil
}

// IsNotFound reports whether err is an HTTP 404.
func IsNotFound(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Status == http.StatusNotFound
}

// IsAccessLost reports whether err is an HTTP 401/403/404, i.e. the runtime's
// credential or task has been revoked/deleted and it can no longer operate.
func IsAccessLost(err error) bool {
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	return ae.Status == http.StatusUnauthorized ||
		ae.Status == http.StatusForbidden ||
		ae.Status == http.StatusNotFound
}

// do performs a request with an explicit token (empty means "use the Multica
// user token"). It never includes remote bodies/URLs in error text. Non-2xx responses
// are returned as *APIError.
func (c *client) do(ctx context.Context, method, path, token string, body any, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return errors.New("multica: build request failed")
	}
	if token == "" {
		token = c.token
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.wsID != "" {
		req.Header.Set("X-Workspace-ID", c.wsID)
	}
	// A 2xx response with nothing to decode is drained bounded, so the
	// keep-alive connection survives the close (an unread body drops it, and
	// the next call pays a fresh TCP+TLS handshake) — mirroring the non-2xx
	// path's hygiene.
	drainLimit := int64(0)
	if out == nil {
		drainLimit = 1 << 20
	}
	resp, err := c.sendRequest(ctx, req, method, path, "multica: transport failed", drainLimit)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out); err != nil {
			return errors.New("multica: invalid response")
		}
	}
	return nil
}

// Register registers a managed cloud runtime and returns its runtime ID.
func (c *client) Register(ctx context.Context, req RegisterRequest) (string, error) {
	daemonID := req.DaemonID
	if daemonID == "" {
		daemonID = deriveDaemonID(req.WorkspaceID, c.name)
	}
	body := map[string]any{
		"workspace_id": req.WorkspaceID,
		"daemon_id":    daemonID,
		"device_name":  req.DeviceName,
		"runtimes": []map[string]string{{
			"name":         c.name,
			"type":         c.provider,
			"status":       "online",
			"runtime_mode": "cloud",
		}},
	}
	var out struct {
		Runtimes []struct {
			ID       string `json:"id"`
			Provider string `json:"provider"`
		} `json:"runtimes"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/daemon/register", "", body, &out); err != nil {
		return "", err
	}
	if len(out.Runtimes) != 1 || out.Runtimes[0].ID == "" || out.Runtimes[0].Provider != c.provider {
		return "", errors.New("multica: invalid runtime registration response")
	}
	c.runtimeID = out.Runtimes[0].ID
	return c.runtimeID, nil
}

// claim performs a single long-poll claim and returns a task, or (nil, nil)
// when the poll is empty.
func (c *client) claim(ctx context.Context) (*Task, error) {
	// parseClaim unwraps the `{"task": ...}` envelope (single shared copy).
	var raw json.RawMessage
	if err := c.do(ctx, http.MethodPost, "/api/daemon/runtimes/"+url.PathEscape(c.runtimeID)+"/tasks/claim", "", map[string]any{}, &raw); err != nil {
		return nil, err
	}
	t, err := parseClaim(raw)
	if err != nil {
		// A deterministic rejection still carries the parsed task so the loop
		// can report the failure for its task ID. An undecodable payload
		// carries nothing reportable and stays a transient-class error.
		if errors.Is(err, errClaimRejected) {
			return &t, err
		}
		return nil, err
	}
	if t.RunID == "" && t.TaskID == "" {
		// Empty poll ({"task": null}).
		return nil, nil
	}
	if err := c.validateClaimIdentity(&t); err != nil {
		return &t, err
	}
	return &t, nil
}

// validateClaimIdentity rejects a claim whose runtime_id/workspace_id disagree
// with the client's own registration, so a misrouted task is never executed.
func (c *client) validateClaimIdentity(t *Task) error {
	if t.RuntimeID != "" && c.runtimeID != "" && t.RuntimeID != c.runtimeID {
		return fmt.Errorf("%w: runtime mismatch", errClaimRejected)
	}
	if t.WorkspaceID != "" && c.wsID != "" && t.WorkspaceID != c.wsID {
		return fmt.Errorf("%w: workspace mismatch", errClaimRejected)
	}
	return nil
}

// ClaimLoop implements Client.ClaimLoop. Only claim errors escalate (exponential backoff to maxBackoff); empty polls sleep pollInterval.
func (c *client) ClaimLoop(ctx context.Context, handle func(ctx context.Context, task Task) error) error {
	errBackoff := claimBackoff
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		task, err := c.claim(ctx)
		switch {
		case err != nil:
			if IsAccessLost(err) {
				return err
			}
			if errors.Is(err, errClaimRejected) {
				// Deterministic rejection: report the failure so the task isn't stranded in dispatched, then poll at the normal cadence.
				if task != nil {
					_ = c.FailTask(ctx, *task, err.Error())
				}
				// A rejection is itself a successful round-trip: reset the
				// escalation like the empty-poll and handled-task paths.
				errBackoff = claimBackoff
				if !sleepCtx(ctx, pollInterval) {
					return ctx.Err()
				}
				continue
			}
			// claim transport/server error: exponential backoff, retry.
			if !sleepCtx(ctx, errBackoff) {
				return ctx.Err()
			}
			errBackoff *= 2
			if errBackoff > maxBackoff {
				errBackoff = maxBackoff
			}
			continue
		case task == nil:
			// empty poll: fixed cadence, no escalation. An empty poll is
			// itself a successful claim round-trip, so it also resets the
			// error escalation ("only claim errors escalate").
			errBackoff = claimBackoff
			if !sleepCtx(ctx, pollInterval) {
				return ctx.Err()
			}
			continue
		}
		errBackoff = claimBackoff

		// Acknowledge the claim via /start before executing, so the leader/
		// server knows the runtime took ownership.
		if err := c.StartTask(ctx, *task); err != nil {
			switch {
			case errStatus(err, http.StatusUnauthorized) || errStatus(err, http.StatusForbidden):
				// Runtime access lost: terminate the loop.
				return err
			case IsNotFound(err):
				// The claimed task is already gone: skip it and keep polling.
				continue
			default:
				// Other /start failure: report it and never run the handler.
				_ = c.FailTask(ctx, *task, "start task: "+err.Error())
				continue
			}
		}
		if herr := handle(ctx, *task); herr != nil {
			_ = c.FailTask(ctx, *task, herr.Error())
		}
	}
}

// errStatus reports whether err wraps an *APIError with the given status.
func errStatus(err error, status int) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Status == status
}

// sleepCtx waits for d, honoring ctx, and returns whether it slept the full
// duration (false means ctx was cancelled).
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func (c *client) StartTask(ctx context.Context, task Task) error {
	return c.taskDo(ctx, task, "/start", map[string]any{}, nil)
}

func (c *client) TaskStatus(ctx context.Context, taskID string) (string, error) {
	var out struct {
		Status string `json:"status"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/daemon/tasks/"+url.PathEscape(taskID)+"/status", "", nil, &out); err != nil {
		// 404 from a deleted task is the daemon's hard-interruption signal;
		// surface it untranslated so the caller can use IsNotFound.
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
	if msg.Content != "" {
		wire["content"] = msg.Content
	}
	if msg.Tool != "" {
		wire["tool"] = msg.Tool
	}
	if msg.CallID != "" {
		wire["call_id"] = msg.CallID
	}
	if msg.Input != nil {
		wire["input"] = msg.Input
	}
	if msg.Output != "" {
		wire["output"] = msg.Output
	}
	if !msg.CreatedAt.IsZero() {
		// Nanosecond precision keeps same-second transcripts in order.
		wire["created_at"] = msg.CreatedAt.UTC().Format(time.RFC3339Nano)
	}
	return c.taskDo(ctx, task, "/messages", map[string]any{"messages": []map[string]any{wire}}, nil)
}

func (c *client) CompleteTask(ctx context.Context, task Task, output string) error {
	body := map[string]any{"output": output}
	return c.taskDo(ctx, task, "/complete", body, nil)
}

func (c *client) FailTask(ctx context.Context, task Task, errMsg string) error {
	body := map[string]any{"error": errMsg, "failure_reason": errMsg}
	return c.taskDo(ctx, task, "/fail", body, nil)
}

func (c *client) CancelAck(ctx context.Context, task Task) error {
	return c.taskDo(ctx, task, "/cancel-ack", map[string]any{}, nil)
}

// taskDo performs a /api/daemon/tasks/{id}... call using the Multica user token
// (daemon-control surface), NOT the task token.
func (c *client) taskDo(ctx context.Context, task Task, suffix string, body, out any) error {
	return c.do(ctx, http.MethodPost, "/api/daemon/tasks/"+url.PathEscape(task.TaskID)+suffix, "", body, out)
}

// issueDo performs an /api/issues/... call using the task-scoped token. It
// refuses to fall back to the PAT: a task-scoped credential is required.
func (c *client) issueDo(ctx context.Context, task Task, method, path string, body, out any) error {
	if task.AuthToken == "" {
		return ErrTaskCredentialRequired
	}
	return c.do(ctx, method, path, task.AuthToken, body, out)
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
	if err := c.issueDo(ctx, task, http.MethodPost, "/api/issues/"+url.PathEscape(task.IssueID)+"/comments", req, &out); err != nil {
		return nil, err
	}
	res := make([]TriggerOutcome, 0, len(out.TriggerOutcomes))
	for _, o := range out.TriggerOutcomes {
		res = append(res, TriggerOutcome{
			TargetType: o.TargetType, TargetID: o.TargetID, Status: o.Status, ReasonCode: o.ReasonCode,
		})
	}
	return res, nil
}

func (c *client) RecordSquadEvaluation(ctx context.Context, task Task, eval Evaluation) error {
	return c.issueDo(ctx, task, http.MethodPost, "/api/issues/"+url.PathEscape(task.IssueID)+"/squad-evaluated",
		map[string]string{"outcome": eval.Outcome, "reason": eval.Reason}, nil)
}

func (c *client) SetIssueStatus(ctx context.Context, task Task, status, revisionMarker string) error {
	rev, err := parseRevision(revisionMarker)
	if err != nil {
		return err
	}
	body := map[string]any{"status": status, "expected_revision": rev}
	return c.issueDo(ctx, task, http.MethodPut, "/api/issues/"+url.PathEscape(task.IssueID), body, nil)
}

// Issue reads an issue using the task-scoped credential.
func (c *client) Issue(ctx context.Context, task Task) (Issue, error) {
	var out struct {
		ID          string               `json:"id"`
		Title       string               `json:"title"`
		Description string               `json:"description"`
		Status      string               `json:"status"`
		Revision    int64                `json:"revision"`
		Attachments []attachmentResponse `json:"attachments"`
	}
	if err := c.issueDo(ctx, task, http.MethodGet, "/api/issues/"+url.PathEscape(task.IssueID), nil, &out); err != nil {
		return Issue{}, err
	}
	attrs := make([]AttachmentRef, 0, len(out.Attachments))
	for _, a := range out.Attachments {
		attrs = append(attrs, attachmentRefFromResponse(a))
	}
	// Description may be null in some responses; leave as zero value if so.
	return Issue{
		ID:          out.ID,
		Title:       out.Title,
		Description: out.Description,
		Status:      out.Status,
		Revision:    out.Revision,
		Attachments: attrs,
	}, nil
}

// HydrateIssue fetches the issue with the task credential and returns the Issue
// plus a copy of task whose IssueRevision, IssueTitle, IssueStatus and
// Attachments are populated from it.
func (c *client) HydrateIssue(ctx context.Context, task Task) (Task, Issue, error) {
	iss, err := c.Issue(ctx, task)
	if err != nil {
		return task, Issue{}, err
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
	task.Attachments = iss.Attachments
	return task, iss, nil
}

type attachmentResponse struct {
	ID          string `json:"id"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	SizeBytes   int64  `json:"size_bytes"`
	DownloadURL string `json:"download_url"`
}

func attachmentRefFromResponse(a attachmentResponse) AttachmentRef {
	return AttachmentRef{
		ID:          a.ID,
		Filename:    a.Filename,
		ContentType: a.ContentType,
		SizeBytes:   a.SizeBytes,
		DownloadURL: a.DownloadURL,
	}
}

// GetAttachment resolves attachment metadata using the task-scoped credential.
func (c *client) GetAttachment(ctx context.Context, task Task, id string) (AttachmentRef, error) {
	if task.AuthToken == "" {
		return AttachmentRef{}, ErrTaskCredentialRequired
	}
	var out attachmentResponse
	if err := c.do(ctx, http.MethodGet, "/api/attachments/"+url.PathEscape(id), task.AuthToken, nil, &out); err != nil {
		return AttachmentRef{}, err
	}
	return attachmentRefFromResponse(out), nil
}

// FetchAttachment downloads attachment bytes. Metadata is resolved first when
// ref.DownloadURL is empty OR ref.SizeBytes <= 0. The hard cap is
// maxAttachmentBytes: a declared size above it is rejected before any download.
func (c *client) FetchAttachment(ctx context.Context, task Task, ref AttachmentRef) ([]byte, error) {
	if ref.DownloadURL == "" || ref.SizeBytes <= 0 {
		resolved, err := c.GetAttachment(ctx, task, ref.ID)
		if err != nil {
			return nil, err
		}
		if ref.DownloadURL == "" {
			ref = resolved
		} else {
			ref.SizeBytes = resolved.SizeBytes
		}
	}
	if ref.SizeBytes > maxAttachmentBytes {
		return nil, ErrAttachmentOversize
	}
	return c.download(ctx, task.AuthToken, ref)
}

// download fetches attachment bytes with size guard and scheme guard. A
// site-relative URL is served by this API and carries the credential; an
// absolute URL is presigned and must be https (loopback http allowed).
func (c *client) download(ctx context.Context, token string, ref AttachmentRef) ([]byte, error) {
	rawURL := ref.DownloadURL
	relative := strings.HasPrefix(rawURL, "/") && !strings.HasPrefix(rawURL, "//")
	if !relative {
		u, err := url.Parse(rawURL)
		if err != nil {
			return nil, errors.New("multica: invalid download URL")
		}
		if u.Scheme == "http" && !isLoopback(u.Hostname()) {
			return nil, errors.New("multica: insecure download URL")
		}
	}

	target := rawURL
	if relative {
		target = c.base + rawURL
	}

	ctx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, errors.New("multica: invalid download URL")
	}
	if relative {
		req.Header.Set("Authorization", "Bearer "+token)
		if c.wsID != "" {
			req.Header.Set("X-Workspace-ID", c.wsID)
		}
	}
	resp, err := c.sendRequest(ctx, req, http.MethodGet, "/api/attachments/"+ref.ID, "multica: download transport failed", 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	// Hard cap regardless of any declared size: read at most hard-limit+1 bytes
	// so an over-limit body is detected without unbounded memory use.
	limited := io.LimitReader(resp.Body, maxAttachmentBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, errors.New("multica: attachment read failed")
	}
	if int64(len(data)) > maxAttachmentBytes {
		return nil, ErrAttachmentOversize
	}
	return data, nil
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// HeartbeatAck is the heartbeat response. Only the fields the runtime acts on
// are decoded; the server may send more.
type HeartbeatAck struct {
	// PendingModelList is a pending model-catalog request: the runtime must
	// answer it via ReportModelList promptly (the server times a request
	// out 30s after creation).
	PendingModelList *struct {
		ID string `json:"id"`
	} `json:"pending_model_list"`
	// RuntimeGone reports the runtime row no longer exists server-side.
	RuntimeGone bool `json:"runtime_gone"`
}

func (c *client) Heartbeat(ctx context.Context) (HeartbeatAck, error) {
	if c.runtimeID == "" {
		return HeartbeatAck{}, errors.New("multica: not registered")
	}
	var ack HeartbeatAck
	err := c.do(ctx, http.MethodPost, "/api/daemon/heartbeat", "", map[string]any{
		"runtime_id": c.runtimeID,
	}, &ack)
	return ack, err
}

// runtimeID exposes the registered runtime ID (empty before registration).
func (c *client) RuntimeID() string { return c.runtimeID }

// WorkspaceReadable verifies the Multica user token can read the workspace member list; the response body is discarded with a 1 MiB bound and never echoed in errors.
func (c *client) WorkspaceReadable(ctx context.Context) error {
	const path = "/api/working-agents"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return errors.New("multica: build request failed")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if c.wsID != "" {
		req.Header.Set("X-Workspace-ID", c.wsID)
	}
	resp, err := c.sendRequest(ctx, req, http.MethodGet, path, "multica: transport failed", 1<<20)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

// UploadAttachment uploads one delivered artifact as multipart/form-data with the task-scoped credential (never the user token); the server attaches it to the task's reply.
func (c *client) UploadAttachment(ctx context.Context, task Task, name string, data []byte) (string, error) {
	if task.AuthToken == "" {
		return "", ErrTaskCredentialRequired
	}
	name = sanitizeUploadName(name)

	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	part, err := w.CreateFormFile("file", name)
	if err != nil {
		return "", errors.New("multica: build upload request failed")
	}
	if _, err := part.Write(data); err != nil {
		return "", errors.New("multica: build upload request failed")
	}
	for _, field := range []struct{ key, value string }{
		{"name", name},
		{"task_id", task.TaskID},
	} {
		if err := w.WriteField(field.key, field.value); err != nil {
			return "", errors.New("multica: build upload request failed")
		}
	}
	if err := w.Close(); err != nil {
		return "", errors.New("multica: build upload request failed")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/api/upload-file", &body)
	if err != nil {
		return "", errors.New("multica: build upload request failed")
	}
	req.Header.Set("Authorization", "Bearer "+task.AuthToken)
	req.Header.Set("Content-Type", w.FormDataContentType())
	req.Header.Set("Accept", "application/json")
	if c.wsID != "" {
		req.Header.Set("X-Workspace-ID", c.wsID)
	}
	resp, err := c.sendRequest(ctx, req, http.MethodPost, "/api/upload-file", "multica: upload transport failed", 0)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&out); err != nil {
		return "", errors.New("multica: invalid upload response")
	}
	if strings.TrimSpace(out.ID) == "" {
		return "", errors.New("multica: upload response missing attachment id")
	}
	return out.ID, nil
}

// sanitizeUploadName removes control characters (notably CR/LF) so a filename
// cannot break the multipart part header or the name field.
func sanitizeUploadName(name string) string {
	name = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, name)
	name = strings.TrimSpace(name)
	if name == "" {
		name = "attachment"
	}
	return name
}
