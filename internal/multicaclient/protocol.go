// Package multicaclient implements the Multica daemon protocol: runtime
// registration, task claiming and the task, issue and attachment calls a run
// makes.
//
// Error text never includes remote response bodies or URLs, which may echo
// credentials or task content.
package multicaclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/fayusohenson/multica-ax/internal/journal"
)

// HeartbeatInterval is how often the runtime heartbeats.
var HeartbeatInterval = 15 * time.Second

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

// Task kinds. They alias the journal's run kinds so the two cannot drift.
const (
	KindIssue       = journal.RunKindIssue
	KindChat        = journal.RunKindChat
	KindSquad       = journal.RunKindSquad
	KindQuickCreate = journal.RunKindQuickCreate
)

// Task is one claimed run.
type Task struct {
	RunID       string
	TaskID      string
	RuntimeID   string
	WorkspaceID string
	AgentID     string

	// Kind is KindIssue, KindChat, KindSquad or KindQuickCreate.
	Kind string

	IssueID         string
	IssueIdentifier string
	IssueTitle      string
	IssueStatus     string
	// IssueRevision is set only by HydrateIssue; the claim payload has none.
	IssueRevision string

	ChatSessionID string
	ChatMessage   string

	PriorSessionID string
	// SessionID is the run's provider session, reported to Multica as the
	// resume pointer it hands back as PriorSessionID.
	SessionID string

	RepoURL string

	Attachments []AttachmentRef

	// AuthToken is the task-scoped mat_ credential. It is never persisted or
	// logged.
	AuthToken string

	AgentInstructions string
	// AgentModel is the agent's "provider/model" reference, preferred over the
	// profile's model when set.
	AgentModel string

	// AgentSkills are inline bundles; AgentSkillRefs are resolved by download.
	AgentSkills    []Skill
	AgentSkillRefs []SkillRef
	AgentMCPConfig json.RawMessage

	TriggerCommentID      string
	TriggerCommentContent string
	TriggerAuthorName     string

	CoalescedComments []Comment
	HandoffNote       string

	IsLeaderTask bool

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
}

// Comment is one comment folded into a claim.
type Comment struct {
	AuthorName string
	Content    string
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
	Files     []SkillFileRef
}

// SkillFileRef is the path and digest of one file of a referenced skill.
type SkillFileRef struct {
	Path   string
	SHA256 string
}

// AttachmentRef is one attachment's metadata. NeedsMetadata marks claim refs
// that carry only id and filename and must be resolved before download.
type AttachmentRef struct {
	ID            string
	Filename      string
	ContentType   string
	DownloadURL   string
	SizeBytes     int64
	NeedsMetadata bool
}

// TranscriptMessage is one agent-execution message reported via /messages.
// IdempotencyKey makes provider event replays safe.
type TranscriptMessage struct {
	Type    string // "text" | "thinking" | "tool_use" | "tool_result" | "error"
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
	Outcome string // "action" | "no_action" | "failed"
	Reason  string
}

// TriggerOutcome is the dispatch result of one mention in a posted comment.
type TriggerOutcome struct {
	TargetType string
	TargetID   string
	Status     string
	ReasonCode string
}

// RegisterRequest is the body of POST /api/daemon/register.
type RegisterRequest struct {
	WorkspaceID string
	// DaemonID defaults to a stable ID derived from the workspace and bridge
	// name, so restarts reuse the same runtime.
	DaemonID   string
	DeviceName string
}

// Client is the Multica daemon protocol client.
type Client interface {
	// Register registers a managed cloud runtime and returns its ID.
	Register(ctx context.Context, req RegisterRequest) (runtimeID string, err error)

	// ClaimLoop polls for tasks, acknowledges each with StartTask and runs
	// handle; a handler error is reported via FailTask. It returns ctx.Err()
	// on cancellation, or an error once runtime access is lost (401/403/404).
	ClaimLoop(ctx context.Context, handle func(ctx context.Context, task Task) error) error

	StartTask(ctx context.Context, task Task) error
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

	// FetchAttachment downloads an attachment, resolving metadata first when
	// the download URL or size is unknown.
	FetchAttachment(ctx context.Context, task Task, ref AttachmentRef) ([]byte, error)

	// UploadAttachment uploads an artifact to the task's reply and returns
	// the attachment ID.
	UploadAttachment(ctx context.Context, task Task, name string, data []byte) (attachmentID string, err error)

	Heartbeat(ctx context.Context) (HeartbeatAck, error)

	// RuntimeID is the registered runtime's ID, empty before Register.
	RuntimeID() string

	// ReportModelList answers a pending model-catalog request.
	ReportModelList(ctx context.Context, runtimeID, requestID string, models []ModelEntry, supported bool, errMsg string) error

	// ResolveSkillBundle downloads the bundle a claim's skill ref points at.
	ResolveSkillBundle(ctx context.Context, task Task, ref SkillRef) (Skill, error)

	// WorkspaceReadable verifies the user token can read the workspace.
	WorkspaceReadable(ctx context.Context) error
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
		TaskID      string `json:"task_id"`
		AgentID     string `json:"agent_id"`
		RuntimeID   string `json:"runtime_id"`
		WorkspaceID string `json:"workspace_id"`

		IssueID         string `json:"issue_id"`
		IssueIdentifier string `json:"issue_identifier"`
		IssueTitle      string `json:"issue_title"`
		IssueStatus     string `json:"issue_status"`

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
			ID           string            `json:"id"`
			Instructions string            `json:"instructions"`
			Model        string            `json:"model"`
			Skills       []skillWire       `json:"skills"`
			SkillRefs    []skillRefWire    `json:"skill_refs"`
			CustomEnv    map[string]string `json:"custom_env"`
			CustomArgs   []string          `json:"custom_args"`
			MCPConfig    json.RawMessage   `json:"mcp_config"`
		} `json:"agent"`

		TriggerCommentID      string `json:"trigger_comment_id"`
		TriggerCommentContent string `json:"trigger_comment_content"`
		TriggerAuthorName     string `json:"trigger_author_name"`

		CoalescedComments []struct {
			AuthorName string `json:"author_name"`
			Content    string `json:"content"`
		} `json:"coalesced_comments"`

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

		Repos []struct {
			URL string `json:"url"`
		} `json:"repos"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return Task{}, errors.New("multica: invalid claim payload")
	}
	t := Task{
		RunID:                 p.ID,
		TaskID:                p.TaskID,
		RuntimeID:             p.RuntimeID,
		WorkspaceID:           p.WorkspaceID,
		AgentID:               p.AgentID,
		IssueID:               p.IssueID,
		IssueIdentifier:       p.IssueIdentifier,
		IssueTitle:            p.IssueTitle,
		IssueStatus:           p.IssueStatus,
		ChatSessionID:         p.ChatSessionID,
		ChatMessage:           p.ChatMessage,
		IsLeaderTask:          p.IsLeaderTask,
		AuthToken:             p.AuthToken,
		PriorSessionID:        p.PriorSessionID,
		TriggerCommentID:      p.TriggerCommentID,
		TriggerCommentContent: p.TriggerCommentContent,
		TriggerAuthorName:     p.TriggerAuthorName,
		HandoffNote:           p.HandoffNote,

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
	}
	if t.TaskID == "" {
		// Payloads without task_id route task calls by the run ID.
		t.TaskID = p.ID
	}
	for _, a := range p.ChatMessageAttachments {
		t.Attachments = append(t.Attachments, AttachmentRef{
			ID:            a.ID,
			Filename:      a.Filename,
			ContentType:   a.ContentType,
			NeedsMetadata: true,
		})
	}
	for _, c := range p.CoalescedComments {
		t.CoalescedComments = append(t.CoalescedComments, Comment(c))
	}
	if len(p.Repos) == 1 {
		t.RepoURL = p.Repos[0].URL
	}
	t.Kind = taskKind(t)

	if a := p.Agent; a != nil {
		t.AgentID = a.ID
		t.AgentInstructions = a.Instructions
		t.AgentModel = strings.TrimSpace(a.Model)
		t.AgentSkills = decodeSkills(a.Skills)
		t.AgentSkillRefs = decodeSkillRefs(a.SkillRefs)
		t.AgentMCPConfig = normalizeJSONConfig(a.MCPConfig)
		if len(a.CustomEnv) > 0 || len(a.CustomArgs) > 0 {
			// The actor's env is fixed at server start, and secret-bearing env
			// would break the no-secrets-in-the-actor model.
			return t, fmt.Errorf("%w: agent %q carries custom_env/custom_args; "+
				"this runtime does not inject agent environment or CLI arguments - "+
				"declare credentials as egress rules in the agent binding", errClaimRejected, a.ID)
		}
	}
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

func taskKind(t Task) string {
	switch {
	case t.QuickCreatePrompt != "":
		return KindQuickCreate
	case t.IsLeaderTask:
		return KindSquad
	case t.ChatSessionID != "":
		return KindChat
	default:
		return KindIssue
	}
}

// leaderBridgeNote tells a squad leader, which has no Multica CLI, to end its
// turn with the OUTCOME/REASON header the bridge delivers. It mirrors the
// upstream bridge note.
const leaderBridgeNote = "Squad leader on the Multica AX bridge: this session has no Multica CLI. " +
	"Never run `multica` commands; the bridge performs the delegation comment and the " +
	"evaluation record from the Squad Operating Protocol for you. Do not change code or " +
	"open pull requests. End your turn with a final message in exactly this form:\n\n" +
	"OUTCOME: action | no_action | failed\n" +
	"REASON: <one short line>\n" +
	"<the comment body to post on the issue, using the exact mention markdown from the " +
	"Squad Roster; leave it empty for no_action>"

var nonSlug = regexp.MustCompile(`[^a-z0-9]+`)

// branchName follows the upstream convention Multica's GitHub integration
// uses to link a branch to its issue: the lowercased identifier plus a title
// slug of at most 40 characters, cut at a hyphen.
func branchName(identifier, title string) string {
	slug := strings.Trim(nonSlug.ReplaceAllString(strings.ToLower(title), "-"), "-")
	if len(slug) > 40 {
		slug = slug[:41]
		if i := strings.LastIndex(slug, "-"); i > 0 {
			slug = slug[:i]
		} else {
			slug = slug[:40]
		}
	}
	branch := "multica/" + strings.ToLower(identifier)
	if slug != "" {
		branch += "-" + slug
	}
	return branch
}

// ComposePrompt builds the agent prompt for a claimed task: a subset of the
// upstream prompt, plus the leader bridge note for squad tasks.
func ComposePrompt(t Task) string {
	if t.Kind == KindQuickCreate {
		return composeQuickCreatePrompt(t)
	}
	var b strings.Builder
	switch t.Kind {
	case KindSquad:
		b.WriteString("You lead a Multica squad on the following issue. Follow the Squad Operating Protocol: coordinate, do not do the work yourself.\n")
	case KindChat:
		b.WriteString("You are chatting with a user of a Multica workspace. Reply directly to their message.\n")
	default:
		b.WriteString("Complete the following Multica issue. Return a final summary including code changes, tests and branch/PR links when available.\n")
	}
	if t.RunID != "" {
		b.WriteString("\nMultica task ID (not an issue ID): " + t.RunID + "\n")
	}
	// Attachment names are deliberately not listed: the orchestrator adds a
	// sanitized attachment block.
	if t.Kind == KindChat && t.ChatMessage != "" {
		b.WriteString("\nUser message:\n" + t.ChatMessage + "\n")
	}
	if t.IssueIdentifier != "" {
		b.WriteString("\nIssue: " + t.IssueIdentifier + "\n")
	}
	if t.IssueID != "" {
		b.WriteString("Issue ID: " + t.IssueID + "\n")
	}
	if t.IssueTitle != "" {
		b.WriteString(t.IssueTitle + "\n")
	}
	if t.Kind != KindSquad && t.IssueIdentifier != "" {
		fmt.Fprintf(&b, "\nWhen you change code, push a new branch named %s (never the default branch), open a pull request whose title starts with %q, and put the pull request link in your final summary. Multica links the pull request to this issue through that identifier.\n",
			branchName(t.IssueIdentifier, t.IssueTitle), t.IssueIdentifier+": ")
	}
	if t.AgentInstructions != "" {
		b.WriteString("\nAgent instructions:\n" + t.AgentInstructions + "\n")
	}
	if t.TriggerCommentContent != "" {
		b.WriteString("\nTriggering comment")
		if t.TriggerAuthorName != "" {
			b.WriteString(" by " + t.TriggerAuthorName)
		}
		b.WriteString(":\n" + t.TriggerCommentContent + "\n")
	}
	for _, c := range t.CoalescedComments {
		b.WriteString("\nComment by " + c.AuthorName + ":\n" + c.Content + "\n")
	}
	if t.HandoffNote != "" {
		b.WriteString("\nHandoff:\n" + t.HandoffNote + "\n")
	}
	if t.RepoURL != "" {
		b.WriteString("\nRepository: " + t.RepoURL + "\n")
	}
	if t.Kind == KindSquad {
		b.WriteString("\n" + leaderBridgeNote + "\n")
	}
	return strings.TrimSpace(b.String())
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

// DaemonID builds the stable daemon ID the worker registers with, from the
// workspace and bridge name.
func DaemonID(workspaceID, bridgeName string) string {
	sum := sha256.Sum256([]byte(workspaceID + "\n" + bridgeName))
	return "multica-ax-" + hex.EncodeToString(sum[:])[:32]
}
