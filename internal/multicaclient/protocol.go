// Package multicaclient implements the Multica daemon protocol: runtime
// registration, task claiming and the task, issue and attachment calls a run
// makes.
//
// Error text never includes remote response bodies or URLs, which may echo
// credentials or task content.
package multicaclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/identity"
)

// HeartbeatInterval is how often the runtime heartbeats.
const HeartbeatInterval = 15 * time.Second

// Claim-loop timing; package vars so tests can shrink them.
var (
	pollInterval = 3 * time.Second
	claimBackoff = time.Second
)

const (
	maxBackoff         = 30 * time.Second
	maxAttachmentBytes = 5 << 20
	downloadTimeout    = 2 * time.Minute
)

// Task kinds, derived from the claim by taskKind.
const (
	KindIssue       = "issue"
	KindChat        = "chat"
	KindSquad       = "squad"
	KindQuickCreate = "quick-create"
	KindAutopilot   = "autopilot"
	KindDoc         = "doc"
)

// Task statuses TaskStatus returns once a task has ended.
const (
	TaskCancelled = "cancelled"
	TaskFailed    = "failed"
	TaskCompleted = "completed"
)

// Built-in issue statuses.
const (
	IssueTodo       = "todo"
	IssueBacklog    = "backlog"
	IssueInProgress = "in_progress"
	IssueInReview   = "in_review"
)

// Transcript message types.
const (
	MessageText       = "text"
	MessageThinking   = "thinking"
	MessageToolUse    = "tool_use"
	MessageToolResult = "tool_result"
	MessageError      = "error"
)

// Squad evaluation outcomes.
const (
	OutcomeAction   = "action"
	OutcomeNoAction = "no_action"
	OutcomeFailed   = "failed"
)

// TriggerBlocked is the TriggerOutcome status of a mention that did not
// trigger its target.
const TriggerBlocked = "blocked"

// AssignedToAgent reports whether the issue is assigned to the task's own agent.
func (t Task) AssignedToAgent() bool {
	return t.IssueAssigneeType == "agent" && t.IssueAssigneeID != "" && t.IssueAssigneeID == t.AgentID
}

// Task is one claimed run.
type Task struct {
	TaskID      string
	RuntimeID   string
	WorkspaceID string
	AgentID     string

	// Kind is KindIssue, KindChat, KindSquad, KindQuickCreate, KindAutopilot
	// or KindDoc. A wakeup run is a KindIssue run.
	Kind string

	// DispatchedAt is the claim's dispatch time, echoed verbatim by StartTask.
	DispatchedAt string
	// SupplementCapable is set by StartTask when the server committed the
	// supplement capability for this run.
	SupplementCapable bool

	IssueID         string
	IssueIdentifier string
	IssueTitle      string
	IssueStatus     string
	// IssueAssigneeType ("agent", "member" or "squad") and IssueAssigneeID
	// are the issue's assignee at claim time; empty when unassigned.
	IssueAssigneeType string
	IssueAssigneeID   string
	// IssueRevision is set only by HydrateIssue; the claim payload has none.
	IssueRevision string

	ChatSessionID string
	ChatMessage   string

	PriorSessionID string
	// SessionID is the run's provider session, reported to Multica as the
	// resume pointer it hands back as PriorSessionID.
	SessionID string

	Repos []Repo

	Attachments []AttachmentRef

	// AuthToken is the task-scoped mat_ credential. It is never persisted or
	// logged.
	AuthToken string

	AgentName         string
	AgentInstructions string
	// AgentModel is the agent's "provider/model" reference, preferred over the
	// profile's model when set.
	AgentModel string

	// AgentSkills are inline bundles; AgentSkillRefs are resolved by download.
	AgentSkills    []Skill
	AgentSkillRefs []SkillRef
	// SkillNotices report refs that failed to resolve during Prepare.
	SkillNotices   []string
	AgentMCPConfig json.RawMessage

	// Claim features this runtime does not support; the run reports each one
	// present as a notice.
	PluginHookTools      bool
	RemoteMCPConnections bool
	// CustomEnv and CustomArgs record presence only; values are never kept.
	CustomEnv     bool
	CustomArgs    bool
	ThinkingLevel string
	ServiceTier   string

	TriggerCommentID      string
	TriggerCommentContent string
	TriggerAuthorName     string
	// TriggerAuthorType is "agent" or "member".
	TriggerAuthorType string

	CoalescedComments []Comment
	HandoffNote       string

	IsLeaderTask bool
	SquadName    string

	// WorkspaceContext is the workspace owner's system prompt.
	WorkspaceContext   string
	ProjectDescription string
	// ProjectWorkflow is the server-rendered workflow brief of the issue's
	// project.
	ProjectWorkflow string
	// ParentIssue is the parent of a sub-issue run, distinct from the
	// quick-create ParentIssueID.
	ParentIssue *ParentIssue
	// IssueStatuses are the workspace's active custom statuses;
	// IssueStatusesOmitted counts those the server left out.
	IssueStatuses        []IssueStatus
	IssueStatusesOmitted int

	RequestingUserName string
	InitiatorName      string
	InitiatorType      string
	ChatChannelType    string

	// Quick-create fields. Such a claim has no issue or chat session; the
	// agent creates the issue itself.
	QuickCreatePrompt        string
	QuickCreatePriority      string
	QuickCreateDueDate       string
	QuickCreateAttachmentIDs []string
	QuickCreateSourceContext json.RawMessage
	ProjectID                string
	ProjectTitle             string
	ParentIssueID            string
	ParentIssueIdentifier    string
	// SquadID is the squad picked in the quick-create modal; the claimed agent
	// is its leader.
	SquadID string

	// Autopilot fields of a run-only autopilot, which has no issue.
	AutopilotRunID          string
	AutopilotID             string
	AutopilotTitle          string
	AutopilotDescription    string
	AutopilotSource         string
	AutopilotTriggerPayload json.RawMessage

	// Doc discussion fields; DocThreadID is the discussion's first comment.
	DocID                string
	DocThreadID          string
	DocCommentID         string
	DocTitle             string
	DocThreadQuote       string
	DocCommentContent    string
	DocCommentAuthorName string

	// Wakeup fields of an issue run a wakeup started. WakeupSystemRule is set
	// for platform rules; WakeupJoined is the text of wakeups that joined
	// this run.
	WakeupID         string
	WakeupSystemRule string
	WakeupJoined     string
}

// Repo is one workspace repository. Name, the URL's last path segment without
// ".git", is its checkout directory when a claim has several.
type Repo struct {
	URL         string
	Ref         string
	Name        string
	Description string
}

// Comment is one comment folded into a claim. AuthorType is "agent" or
// "member".
type Comment struct {
	ID         string
	ThreadID   string
	AuthorName string
	AuthorType string
	Content    string
}

// ParentIssue is the parent of a sub-issue.
type ParentIssue struct {
	ID         string
	Identifier string
	Title      string
	Status     string
}

// IssueStatus is one workspace issue status.
type IssueStatus struct {
	Key         string
	Name        string
	Category    string
	Description string
}

// Skill is one Multica skill bundle; Content is the SKILL.md body.
type Skill struct {
	ID          string
	Source      string
	Name        string
	Description string
	Hash        string
	SizeBytes   int64
	Content     string
	Files       []SkillFile
}

// SkillFile is one supporting file inside a skill bundle.
type SkillFile struct {
	Path    string
	Content string
	SHA256  string
}

// SkillRef is a hash-only skill reference resolved by ResolveSkillBundle.
type SkillRef struct {
	ID        string
	Source    string
	Name      string
	Hash      string
	SizeBytes int64
}

// AttachmentRef is one attachment's metadata. A claim ref carries no
// DownloadURL and must be resolved before download.
type AttachmentRef struct {
	ID          string
	Filename    string
	ContentType string
	DownloadURL string
	SizeBytes   int64
}

// TranscriptMessage is one agent-execution message reported via /messages.
// IdempotencyKey makes provider event replays safe.
type TranscriptMessage struct {
	Type    string // a Message* type
	Content string
	Tool    string
	CallID  string
	Input   any
	Output  string

	Seq            int
	IdempotencyKey string
	CreatedAt      time.Time
}

// Evaluation is a squad-leader evaluation recorded via /squad-evaluated.
type Evaluation struct {
	Outcome string // an Outcome* value
	Reason  string
}

// TriggerOutcome is the dispatch result of one mention in a posted comment.
type TriggerOutcome struct {
	TargetType string
	TargetID   string
	Status     string
	ReasonCode string
}

// RegisteredRuntime is a registered runtime and the profile and harness it serves.
type RegisteredRuntime struct {
	ID       string
	Profile  string
	Harness  string
	Provider string
}

// API is the Multica surface usable before registration.
type API interface {
	// Register registers each profile's runtimes under its daemon ID and
	// returns the client serving them.
	Register(ctx context.Context, hosts []identity.Host) (Client, error)

	// WorkspaceReadable verifies the user token can read the workspace.
	WorkspaceReadable(ctx context.Context) error
}

// ClaimHooks plug a caller's concurrency control and task preparation into
// ClaimLoop. Only Handle is required.
type ClaimHooks struct {
	// Acquire blocks until a slot is free and returns its release func; the
	// loop calls it before each claim so no task is claimed without capacity.
	Acquire func(ctx context.Context) (release func(), err error)
	// Prepare runs while the task is still preparing (claimed, not started),
	// the only time Multica serves skill bundles. The prepare lease is
	// extended while it runs.
	Prepare func(ctx context.Context, task *Task)
	// Handle runs a started task and must call release exactly once.
	Handle func(ctx context.Context, task Task, release func())
}

// Client is the Multica daemon protocol client of registered runtimes.
type Client interface {
	// ClaimLoop polls every registered runtime for tasks. Each claim first
	// takes a slot from hooks.Acquire, then runs hooks.Prepare, acknowledges
	// the task with StartTask and runs hooks.Handle, which owns reporting the
	// task's outcome and the slot's release. It returns ctx.Err() on
	// cancellation, or an error once runtime access is lost (401, 403 or 404
	// for any runtime), after in-flight handlers return.
	ClaimLoop(ctx context.Context, hooks ClaimHooks) error

	// WakeLoop listens on Multica's WebSocket for wake hints, reconnecting
	// with backoff, and returns ctx.Err() on cancellation. A task hint makes
	// ClaimLoop poll at once; polling stays the fallback.
	WakeLoop(ctx context.Context, hooks WakeHooks) error

	// StartTask acknowledges the claim and sets task.SupplementCapable from
	// the server's response.
	StartTask(ctx context.Context, task *Task) error
	TaskStatus(ctx context.Context, taskID string) (string, error)
	PostTranscript(ctx context.Context, task Task, msg TranscriptMessage) error
	CompleteTask(ctx context.Context, task Task, output string) error
	FailTask(ctx context.Context, task Task, errMsg string) error
	// PinTaskSession records task.SessionID as the task's resume pointer
	// mid-run; it is a no-op without one.
	PinTaskSession(ctx context.Context, task Task) error
	CancelAck(ctx context.Context, task Task) error
	PostComment(ctx context.Context, task Task, body string) ([]TriggerOutcome, error)
	RecordSquadEvaluation(ctx context.Context, task Task, eval Evaluation) error
	SetIssueStatus(ctx context.Context, task Task, status, revisionMarker string) error

	// HydrateIssue reads the task's issue with the task credential and
	// returns a copy of task with IssueRevision, IssueTitle, IssueStatus and
	// Attachments filled from it.
	HydrateIssue(ctx context.Context, task Task) (Task, error)

	// GetAttachment resolves an attachment's metadata.
	GetAttachment(ctx context.Context, task Task, id string) (AttachmentRef, error)

	// FetchAttachment downloads an attachment whose metadata is resolved
	// (see GetAttachment).
	FetchAttachment(ctx context.Context, task Task, ref AttachmentRef) ([]byte, error)

	// UploadAttachment uploads an artifact to the task's reply and returns
	// the attachment ID.
	UploadAttachment(ctx context.Context, task Task, name string, data []byte) (attachmentID string, err error)

	// Heartbeat returns one result per runtime, in Runtimes order.
	Heartbeat(ctx context.Context) []RuntimeHeartbeat

	// Deregister marks the registered runtimes offline.
	Deregister(ctx context.Context) error

	// Runtimes lists the registered runtimes, sorted.
	Runtimes() []RegisteredRuntime

	// ReportUsage records the task's per-model token usage, adding it to
	// Multica's usage metrics; empty usage is a no-op.
	ReportUsage(ctx context.Context, task Task, usage []UsageEntry) error

	// ReportModelList answers a pending model-catalog request; a non-empty
	// errMsg reports it failed and unsupported.
	ReportModelList(ctx context.Context, runtimeID, requestID string, models []ModelEntry, errMsg string) error

	// ResolveSkillBundle downloads the bundle a claim's skill ref points at.
	ResolveSkillBundle(ctx context.Context, task Task, ref SkillRef) (Skill, error)

	// ClaimSupplement claims the task's next pending supplement, or returns
	// nil when none is pending.
	ClaimSupplement(ctx context.Context, task Task) (*Supplement, error)
	// AckSupplement reports whether a claimed supplement reached the agent.
	AckSupplement(ctx context.Context, task Task, commentID string, delivered bool, reason string) error
}

// ErrRevisionMarkerRequired is returned by SetIssueStatus when the revision
// marker is not a positive integer.
var ErrRevisionMarkerRequired = errors.New("multica: revision marker required")

// ErrTaskCredentialRequired is returned when a task-scoped call has no task
// token; the client never falls back to the user token.
var ErrTaskCredentialRequired = errors.New("multica: task credential required")

// ErrAttachmentOversize is returned when an attachment exceeds the size cap.
var ErrAttachmentOversize = errors.New("multica: attachment exceeds size limit")

// errClaimRejected marks a deterministic claim rejection. Re-polling cannot
// fix it, so the claim loop fails the task instead of backing off.
var errClaimRejected = errors.New("multica: claim rejected")

// parseClaim decodes a `{"task": ...}` claim response; a null task yields the
// zero Task.
func parseClaim(raw json.RawMessage) (Task, error) {
	var env struct {
		Task json.RawMessage `json:"task"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return Task{}, errors.New("multica: invalid claim response")
	}
	if len(env.Task) == 0 || string(env.Task) == "null" {
		return Task{}, nil
	}
	return decodeTask(env.Task)
}

// decodeTask maps the claim payload. On errClaimRejected the parsed task is
// still returned so the caller can fail it by ID.
func decodeTask(raw json.RawMessage) (Task, error) {
	var p struct {
		ID          string `json:"id"`
		AgentID     string `json:"agent_id"`
		RuntimeID   string `json:"runtime_id"`
		WorkspaceID string `json:"workspace_id"`

		DispatchedAt string `json:"dispatched_at"`

		IssueID           string `json:"issue_id"`
		IssueIdentifier   string `json:"issue_identifier"`
		IssueTitle        string `json:"issue_title"`
		IssueStatus       string `json:"issue_status"`
		IssueAssigneeType string `json:"issue_assignee_type"`
		IssueAssigneeID   string `json:"issue_assignee_id"`

		ChatSessionID          string `json:"chat_session_id"`
		ChatMessage            string `json:"chat_message"`
		ChatMessageAttachments []struct {
			ID          string `json:"id"`
			Filename    string `json:"filename"`
			ContentType string `json:"content_type"`
		} `json:"chat_message_attachments"`

		IsLeaderTask   bool   `json:"is_leader_task"`
		AuthToken      string `json:"auth_token"`
		PriorSessionID string `json:"prior_session_id"`

		Agent *struct {
			ID            string          `json:"id"`
			Name          string          `json:"name"`
			Instructions  string          `json:"instructions"`
			Model         string          `json:"model"`
			Skills        []skillWire     `json:"skills"`
			SkillRefs     []skillRefWire  `json:"skill_refs"`
			CustomEnv     json.RawMessage `json:"custom_env"`
			CustomArgs    json.RawMessage `json:"custom_args"`
			MCPConfig     json.RawMessage `json:"mcp_config"`
			ThinkingLevel string          `json:"thinking_level"`
			ServiceTier   string          `json:"service_tier"`
		} `json:"agent"`

		PluginHookTools      json.RawMessage `json:"plugin_hook_tools"`
		RemoteMCPConnections json.RawMessage `json:"remote_mcp_connections"`

		TriggerCommentID      string `json:"trigger_comment_id"`
		TriggerCommentContent string `json:"trigger_comment_content"`
		TriggerAuthorName     string `json:"trigger_author_name"`
		TriggerAuthorType     string `json:"trigger_author_type"`

		CoalescedComments []struct {
			ID         string `json:"id"`
			ThreadID   string `json:"thread_id"`
			AuthorName string `json:"author_name"`
			AuthorType string `json:"author_type"`
			Content    string `json:"content"`
		} `json:"coalesced_comments"`

		SquadName          string `json:"squad_name"`
		WorkspaceContext   string `json:"workspace_context"`
		ProjectDescription string `json:"project_description"`
		ProjectWorkflow    *struct {
			Brief string `json:"brief"`
		} `json:"project_workflow"`
		ParentIssue *struct {
			ID         string `json:"id"`
			Identifier string `json:"identifier"`
			Title      string `json:"title"`
			Status     string `json:"status"`
		} `json:"parent_issue"`
		IssueStatuses []struct {
			Key         string `json:"key"`
			Name        string `json:"name"`
			Category    string `json:"category"`
			Description string `json:"description"`
		} `json:"issue_statuses"`
		IssueStatusesOmitted int    `json:"issue_statuses_omitted"`
		RequestingUserName   string `json:"requesting_user_name"`
		InitiatorName        string `json:"initiator_name"`
		InitiatorType        string `json:"initiator_type"`
		ChatChannelType      string `json:"chat_channel_type"`

		HandoffNote string `json:"handoff_note"`

		QuickCreatePrompt        string          `json:"quick_create_prompt"`
		QuickCreatePriority      string          `json:"quick_create_priority"`
		QuickCreateDueDate       string          `json:"quick_create_due_date"`
		QuickCreateAttachmentIDs []string        `json:"quick_create_attachment_ids"`
		QuickCreateSourceContext json.RawMessage `json:"quick_create_source_context"`
		ProjectID                string          `json:"project_id"`
		ProjectTitle             string          `json:"project_title"`
		ParentIssueID            string          `json:"parent_issue_id"`
		ParentIssueIdentifier    string          `json:"parent_issue_identifier"`
		SquadID                  string          `json:"squad_id"`

		AutopilotRunID          string          `json:"autopilot_run_id"`
		AutopilotID             string          `json:"autopilot_id"`
		AutopilotTitle          string          `json:"autopilot_title"`
		AutopilotDescription    string          `json:"autopilot_description"`
		AutopilotSource         string          `json:"autopilot_source"`
		AutopilotTriggerPayload json.RawMessage `json:"autopilot_trigger_payload"`

		DocID                string `json:"doc_id"`
		DocThreadID          string `json:"doc_thread_id"`
		DocCommentID         string `json:"doc_comment_id"`
		DocTitle             string `json:"doc_title"`
		DocThreadQuote       string `json:"doc_thread_quote"`
		DocCommentContent    string `json:"doc_comment_content"`
		DocCommentAuthorName string `json:"doc_comment_author_name"`

		WakeupID         string `json:"wakeup_id"`
		WakeupSystemRule string `json:"wakeup_system_rule"`
		WakeupJoined     string `json:"wakeup_joined"`

		Repos []struct {
			URL         string `json:"url"`
			Ref         string `json:"ref"`
			Description string `json:"description"`
		} `json:"repos"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return Task{}, errors.New("multica: invalid claim payload")
	}
	t := Task{
		TaskID:                p.ID,
		DispatchedAt:          p.DispatchedAt,
		RuntimeID:             p.RuntimeID,
		WorkspaceID:           p.WorkspaceID,
		AgentID:               p.AgentID,
		IssueID:               p.IssueID,
		IssueIdentifier:       p.IssueIdentifier,
		IssueTitle:            p.IssueTitle,
		IssueStatus:           p.IssueStatus,
		IssueAssigneeType:     p.IssueAssigneeType,
		IssueAssigneeID:       p.IssueAssigneeID,
		ChatSessionID:         p.ChatSessionID,
		ChatMessage:           p.ChatMessage,
		IsLeaderTask:          p.IsLeaderTask,
		AuthToken:             p.AuthToken,
		PriorSessionID:        p.PriorSessionID,
		TriggerCommentID:      p.TriggerCommentID,
		TriggerCommentContent: p.TriggerCommentContent,
		TriggerAuthorName:     p.TriggerAuthorName,
		TriggerAuthorType:     p.TriggerAuthorType,
		HandoffNote:           p.HandoffNote,

		SquadName:            p.SquadName,
		WorkspaceContext:     p.WorkspaceContext,
		ProjectDescription:   p.ProjectDescription,
		IssueStatusesOmitted: p.IssueStatusesOmitted,
		RequestingUserName:   p.RequestingUserName,
		InitiatorName:        p.InitiatorName,
		InitiatorType:        p.InitiatorType,
		ChatChannelType:      p.ChatChannelType,

		QuickCreatePrompt:        p.QuickCreatePrompt,
		QuickCreatePriority:      p.QuickCreatePriority,
		QuickCreateDueDate:       p.QuickCreateDueDate,
		QuickCreateAttachmentIDs: p.QuickCreateAttachmentIDs,
		QuickCreateSourceContext: normalizeJSONConfig(p.QuickCreateSourceContext),
		ProjectID:                p.ProjectID,
		ProjectTitle:             p.ProjectTitle,
		ParentIssueID:            p.ParentIssueID,
		ParentIssueIdentifier:    p.ParentIssueIdentifier,
		SquadID:                  p.SquadID,

		AutopilotRunID:          p.AutopilotRunID,
		AutopilotID:             p.AutopilotID,
		AutopilotTitle:          p.AutopilotTitle,
		AutopilotDescription:    p.AutopilotDescription,
		AutopilotSource:         p.AutopilotSource,
		AutopilotTriggerPayload: normalizeJSONConfig(p.AutopilotTriggerPayload),

		DocID:                p.DocID,
		DocThreadID:          p.DocThreadID,
		DocCommentID:         p.DocCommentID,
		DocTitle:             p.DocTitle,
		DocThreadQuote:       p.DocThreadQuote,
		DocCommentContent:    p.DocCommentContent,
		DocCommentAuthorName: p.DocCommentAuthorName,

		WakeupID:         p.WakeupID,
		WakeupSystemRule: p.WakeupSystemRule,
		WakeupJoined:     p.WakeupJoined,

		PluginHookTools:      jsonPresent(p.PluginHookTools),
		RemoteMCPConnections: jsonPresent(p.RemoteMCPConnections),
	}
	for _, a := range p.ChatMessageAttachments {
		t.Attachments = append(t.Attachments, AttachmentRef{ID: a.ID, Filename: a.Filename, ContentType: a.ContentType})
	}
	for _, c := range p.CoalescedComments {
		t.CoalescedComments = append(t.CoalescedComments, Comment(c))
	}
	if w := p.ProjectWorkflow; w != nil {
		t.ProjectWorkflow = w.Brief
	}
	if pi := p.ParentIssue; pi != nil {
		t.ParentIssue = &ParentIssue{ID: pi.ID, Identifier: pi.Identifier, Title: pi.Title, Status: pi.Status}
	}
	for _, st := range p.IssueStatuses {
		t.IssueStatuses = append(t.IssueStatuses, IssueStatus(st))
	}
	for _, r := range p.Repos {
		if r.URL != "" {
			t.Repos = append(t.Repos, Repo{URL: r.URL, Ref: r.Ref, Name: repoName(r.URL), Description: r.Description})
		}
	}
	t.Kind = taskKind(t)

	if a := p.Agent; a != nil {
		t.AgentID = a.ID
		t.AgentName = a.Name
		t.AgentInstructions = a.Instructions
		t.AgentModel = strings.TrimSpace(a.Model)
		t.AgentSkills = decodeSkills(a.Skills)
		t.AgentSkillRefs = decodeSkillRefs(a.SkillRefs)
		t.AgentMCPConfig = normalizeJSONConfig(a.MCPConfig)
		t.ThinkingLevel = a.ThinkingLevel
		t.ServiceTier = a.ServiceTier
		t.CustomEnv = jsonPresent(a.CustomEnv)
		t.CustomArgs = jsonPresent(a.CustomArgs)
	}
	if t.Kind == KindDoc && t.DocThreadID == "" {
		return t, fmt.Errorf("%w: doc claim has no doc_thread_id", errClaimRejected)
	}
	if err := validateCommandIDs(t); err != nil {
		return t, fmt.Errorf("%w: %w", errClaimRejected, err)
	}
	nameRepos(t.Repos)
	if t.Kind == KindQuickCreate {
		if err := validateQuickCreate(t); err != nil {
			return t, fmt.Errorf("%w: %w", errClaimRejected, err)
		}
	}
	// Reject a malformed task token before it reaches the server or a Secret.
	if !strings.HasPrefix(p.AuthToken, "mat_") {
		return t, fmt.Errorf("%w: auth_token is not a task token", errClaimRejected)
	}
	return t, nil
}

// normalizeJSONConfig maps an absent, blank or null raw-JSON field to nil.
// json decodes null into an empty RawMessage, which then fails to re-marshal.
func normalizeJSONConfig(raw json.RawMessage) json.RawMessage {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	return json.RawMessage(trimmed)
}

// jsonPresent reports whether raw holds a value other than null or an empty
// array or object.
func jsonPresent(raw json.RawMessage) bool {
	switch strings.TrimSpace(string(raw)) {
	case "", "null", "[]", "{}":
		return false
	}
	return true
}

// repoName derives a checkout directory from a repository URL's last path
// segment.
func repoName(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(path.Base(strings.TrimRight(u.Path, "/")), ".git")
}

// nameRepos gives several repositories, checked out side by side, distinct
// directory names: a name two share is prefixed with its URL's owner segment,
// and a clash left is numbered. A repository without a usable name gets an
// empty one, for the run to skip.
func nameRepos(repos []Repo) {
	if len(repos) < 2 {
		return
	}
	count := map[string]int{}
	for i := range repos {
		if !agentapi.IsRepoDir(repos[i].Name) {
			repos[i].Name = ""
			continue
		}
		count[repos[i].Name]++
	}
	taken := map[string]bool{}
	for _, r := range repos {
		if count[r.Name] == 1 {
			taken[r.Name] = true
		}
	}
	for i, r := range repos {
		if count[r.Name] < 2 {
			continue
		}
		name := r.Name
		if owner := repoOwner(r.URL); agentapi.IsRepoDir(owner) {
			name = owner + "-" + name
		}
		candidate := name
		for n := 2; taken[candidate]; n++ {
			candidate = fmt.Sprintf("%s-%d", name, n)
		}
		taken[candidate] = true
		repos[i].Name = candidate
	}
}

// repoOwner is the path segment before a repository URL's last one.
func repoOwner(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	dir := path.Dir(strings.TrimRight(u.Path, "/"))
	if dir == "/" || dir == "." {
		return ""
	}
	return path.Base(dir)
}

// validateCommandIDs rejects IDs that the autopilot, doc and wakeup prompts
// interpolate into shell commands unless they are UUIDs.
func validateCommandIDs(t Task) error {
	ids := [][2]string{{"doc_id", t.DocID}, {"doc_thread_id", t.DocThreadID}, {"autopilot_id", t.AutopilotID}, {"wakeup_id", t.WakeupID}}
	if t.WakeupID != "" {
		if t.IssueID == "" {
			return errors.New("wakeup claim has no issue_id")
		}
		ids = append(ids, [2]string{"issue_id", t.IssueID}, [2]string{"trigger_comment_id", t.TriggerCommentID})
	}
	for _, id := range ids {
		if id[1] != "" && !uuidRe.MatchString(id[1]) {
			return fmt.Errorf("%s is not a UUID", id[0])
		}
	}
	return nil
}

// taskKind mirrors the server's precedence, where a chat session wins over an
// autopilot run. An autopilot run with an issue is an issue run.
func taskKind(t Task) string {
	switch {
	case t.QuickCreatePrompt != "":
		return KindQuickCreate
	case t.IsLeaderTask:
		return KindSquad
	case t.ChatSessionID != "":
		return KindChat
	case t.AutopilotRunID != "" && t.IssueID == "":
		return KindAutopilot
	case t.DocID != "":
		return KindDoc
	default:
		return KindIssue
	}
}

// parseRevision parses a revision marker into the positive expected_revision
// upstream requires.
func parseRevision(marker string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(marker), 10, 64)
	if err != nil || n < 1 {
		return 0, ErrRevisionMarkerRequired
	}
	return n, nil
}
