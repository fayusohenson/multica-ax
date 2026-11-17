// Package multicaclient implements the Multica daemon protocol client used by
// the substrate runtime to claim and execute tasks on the Multica server.
//
// All error text in this
// package deliberately omits remote response bodies and URLs, which may echo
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

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/journal"
)

// Provider is the fallback runtime provider constant this client registers
// as when the config leaves multica.provider unset. It is deliberately
// harness-agnostic: one bridge identity that may later serve more than one
// agent backend. It must be a unique string Multica keys runtimes on
// (workspace_id, daemon_id, provider).
const Provider = config.DefaultMulticaProvider

// HeartbeatInterval is how often the client heartbeats while alive. Exposed as
// a package var so tests can shorten it.
var HeartbeatInterval = 15 * time.Second

// maxBackoff caps the claim-loop reconnect/backoff delay.
const maxBackoff = 30 * time.Second

// pollInterval is the steady-state claim poll interval between empty polls.
// Package var so tests can shrink it.
var pollInterval = 3 * time.Second

// maxAttachmentBytes bounds a single attachment download.
const maxAttachmentBytes = 5 << 20

// Kind values reported by decodeTask. They are aliases of journal.RunKind's
// untyped constants so the two vocabularies cannot drift; the dependency
// points multicaclient → journal because the journal must not depend on the
// protocol package.
const (
	KindIssue = journal.RunKindIssue
	KindChat  = journal.RunKindChat
	KindSquad = journal.RunKindSquad
)

const downloadTimeout = 2 * time.Minute

// Task is one claimed run. Fields mirror the claim payload (§3 of the
// extraction doc).
type Task struct {
	RunID       string
	TaskID      string
	RuntimeID   string
	WorkspaceID string
	AgentID     string

	// Kind is "issue" | "chat" | "squad"; see KindIssue/KindChat/KindSquad.
	Kind string

	// Prompt is the composed task content. Empty means "compose from the
	// fields below"; see ComposePrompt.
	Prompt string

	IssueID         string
	IssueIdentifier string
	IssueTitle      string
	IssueStatus     string
	IssueRevision   string // set only by HydrateIssue from the fetched issue; the claim payload has no issue_revision field

	ChatSessionID string
	ChatMessage   string

	PriorSessionID string

	RepoURL string
	Branch  string

	Attachments []AttachmentRef

	// AuthToken is the task-scoped credential (prefix mat_) minted at claim
	// time. It is NEVER persisted or logged.
	AuthToken string

	AgentInstructions string

	// AgentModel is the agent's per-agent model reference (OpenCode
	// provider/id[#variant]) from the claim payload, when set. The
	// orchestrator prefers it over the profile's model.
	AgentModel string

	// AgentSkills and AgentSkillRefs carry the agent's Multica skills:
	// inline bundles (content included) and hash-only refs the bridge
	// resolves by download. CustomEnv/CustomArgs/MCPConfig carry the rest of
	// the agent's per-agent configuration; env and args are rejected at
	// claim time, MCP is honored through the profile's egress allowlist.
	AgentSkills     []Skill
	AgentSkillRefs  []SkillRef
	AgentCustomEnv  map[string]string
	AgentCustomArgs []string
	AgentMCPConfig  json.RawMessage

	TriggerCommentID      string
	TriggerCommentContent string
	TriggerAuthorName     string

	CoalescedComments []Comment
	HandoffNote       string

	IsLeaderTask bool
}

// Comment is one folded/coalesced comment or the triggering comment.
type Comment struct {
	AuthorName string
	Content    string
}

// Skill is one Multica skill bundle (server/internal/service AgentSkillData).
// Content is the SKILL.md body; Files are supporting files.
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

// SkillRef is a hash-only skill reference the bridge resolves by download
// (server AgentSkillRefData).
type SkillRef struct {
	ID        string
	Source    string
	Name      string
	Hash      string
	SizeBytes int64
	Files     []SkillFileRef
}

// SkillFileRef is one file of a referenced skill: path and digest only; the
// content arrives with the resolved bundle.
type SkillFileRef struct {
	Path   string
	SHA256 string
}

// AttachmentRef references one attachment's metadata. NeedsMetadata is set on
// claim refs that only carry id + filename and must be resolved via
// GetAttachment before download.
type AttachmentRef struct {
	ID            string
	Filename      string
	ContentType   string
	DownloadURL   string
	SizeBytes     int64
	NeedsMetadata bool
}

// TranscriptMessage is one agent-execution message reported back to the server
// via /messages. IdempotencyKey scopes provider event replays to this task.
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

// TriggerOutcome describes the dispatch result of one mention target in a
// posted comment (see /api/issues/{id}/comments trigger_outcomes).
type TriggerOutcome struct {
	TargetType string
	TargetID   string
	Status     string // "ok" | "blocked" | ...
	ReasonCode string
}

// Issue is the subset of IssueResponse the client consumes.
type Issue struct {
	ID          string
	Title       string
	Description string
	Status      string
	Revision    int64
	Attachments []AttachmentRef
}

// RegisterRequest is the body of POST /api/daemon/register.
type RegisterRequest struct {
	WorkspaceID string
	DaemonID    string
	DeviceName  string
}

// Client is the Multica daemon protocol client.
type Client interface {
	// Register registers a managed cloud runtime and returns its runtime ID.
	// A stable daemon_id is derived from the workspace ID + bridge name when
	// req.DaemonID is empty, so restarts reuse the same runtime.
	Register(ctx context.Context, req RegisterRequest) (runtimeID string, err error)

	// ClaimLoop long-polls POST /api/daemon/runtimes/{id}/tasks/claim, invoking
	// handle once per claimed task. Each claimed task is acknowledged with
	// StartTask (upstream's /start) before handle runs. On a handler error the
	// loop reports the failure via FailTask (best effort) and keeps claiming.
	// It returns ctx.Err() on cancellation, or an error when runtime access is
	// lost (401/403/404).
	ClaimLoop(ctx context.Context, handle func(ctx context.Context, task Task) error) error

	StartTask(ctx context.Context, task Task) error
	TaskStatus(ctx context.Context, taskID string) (string, error)
	PostTranscript(ctx context.Context, task Task, msg TranscriptMessage) error
	CompleteTask(ctx context.Context, task Task, output string) error
	FailTask(ctx context.Context, task Task, errMsg string) error
	CancelAck(ctx context.Context, task Task) error
	PostComment(ctx context.Context, task Task, body string) ([]TriggerOutcome, error)
	RecordSquadEvaluation(ctx context.Context, task Task, eval Evaluation) error
	SetIssueStatus(ctx context.Context, task Task, status, revisionMarker string) error

	// Issue reads an issue using the task-scoped credential.
	Issue(ctx context.Context, task Task) (Issue, error)

	// HydrateIssue fetches GET /api/issues/{id} with the task credential and
	// returns the Issue plus a copy of task with IssueRevision, IssueTitle,
	// IssueStatus and Attachments populated from it.
	HydrateIssue(ctx context.Context, task Task) (Task, Issue, error)

	// GetAttachment resolves attachment metadata (download_url, size, content
	// type) for an id, using the task-scoped credential.
	GetAttachment(ctx context.Context, task Task, id string) (AttachmentRef, error)

	// FetchAttachment downloads attachment bytes. When ref.DownloadURL is empty
	// the metadata is resolved first.
	FetchAttachment(ctx context.Context, task Task, ref AttachmentRef) ([]byte, error)

	// UploadAttachment uploads one artifact and attaches it to the task's
	// reply. It posts multipart/form-data to /api/upload-file with the task
	// credential and returns the attachment ID; an empty ID is an error.
	UploadAttachment(ctx context.Context, task Task, name string, data []byte) (attachmentID string, err error)

	// Heartbeat heartbeats the runtime and returns the ack (pending
	// model-list requests, runtime-gone signal).
	Heartbeat(ctx context.Context) (HeartbeatAck, error)

	// RuntimeID is the registered runtime's ID, empty before registration.
	RuntimeID() string

	// ReportModelList answers a pending model-catalog request with the
	// runtime's profile-backed models.
	ReportModelList(ctx context.Context, runtimeID, requestID string, models []ModelEntry, supported bool, errMsg string) error

	// ResolveSkillBundle downloads one skill bundle referenced by a claim.
	ResolveSkillBundle(ctx context.Context, task Task, ref SkillRef) (Skill, error)

	// WorkspaceReadable verifies the Multica user token can read the workspace
	// member list (GET /api/working-agents). It discards a bounded response
	// body and never echoes the body or URL in an error.
	WorkspaceReadable(ctx context.Context) error
}

// parseClaim maps a raw claim payload (`{"task": {...}}` or `{"task": null}`)
// into a Task, or nil when the poll returned no task. It does NOT fetch the
// issue; prompt composition is ComposePrompt's job.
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

// decodeTask maps the AgentTaskResponse claim payload (extraction §3).
// normalizeJSONConfig normalizes an optional raw-JSON claim field: absent,
// whitespace-only, or literal `null` (a SQL NULL mcp_config serializes as
// null) all become nil. This matters because Go's json package decodes a
// JSON null into an EMPTY RawMessage, which cannot re-marshal — every
// json.Marshal of the task would fail with "unexpected end of JSON input"
// and kill the claim for agents without MCP configuration.
func normalizeJSONConfig(raw json.RawMessage) json.RawMessage {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	return json.RawMessage(trimmed)
}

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

		ChatSessionID         string `json:"chat_session_id"`
		ChatMessage           string `json:"chat_message"`
		ChatMessageAttachment []struct {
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
			McpConfig    json.RawMessage   `json:"mcp_config"`
		} `json:"agent"`

		TriggerCommentID      string `json:"trigger_comment_id"`
		TriggerCommentContent string `json:"trigger_comment_content"`
		TriggerAuthorName     string `json:"trigger_author_name"`

		CoalescedComments []struct {
			AuthorName string `json:"author_name"`
			Content    string `json:"content"`
		} `json:"coalesced_comments"`

		HandoffNote string `json:"handoff_note"`

		Repos []struct {
			URL         string `json:"url"`
			Description string `json:"description"`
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
	}
	if t.TaskID == "" {
		// Older payloads carry no separate task_id; `id` is then both the
		// run ID and the task routing key (/api/daemon/tasks/{id}/...).
		t.TaskID = p.ID
	}
	if p.Agent != nil {
		t.AgentID = p.Agent.ID
		t.AgentInstructions = p.Agent.Instructions
		t.AgentModel = strings.TrimSpace(p.Agent.Model)
		t.AgentSkills = decodeSkills(p.Agent.Skills)
		t.AgentSkillRefs = decodeSkillRefs(p.Agent.SkillRefs)
		t.AgentCustomEnv = p.Agent.CustomEnv
		t.AgentCustomArgs = p.Agent.CustomArgs
		t.AgentMCPConfig = normalizeJSONConfig(p.Agent.McpConfig)
		if len(t.AgentCustomEnv) > 0 || len(t.AgentCustomArgs) > 0 {
			// Explicit, not silent: the runtime cannot inject agent
			// environment or CLI arguments (env is fixed at actor-server
			// start; a CLI launch is not part of the bridge's design, and
			// secret-bearing env would enter the sandbox, breaking the
			// no-secrets-in-the-actor model). Operators declare credentials
			// as egress rules in the agent's binding instead.
			return t, fmt.Errorf("%w: agent %q carries custom_env/custom_args; "+
				"this runtime does not inject agent environment or CLI arguments - "+
				"declare credentials as egress rules in the agent binding", errClaimRejected, p.Agent.ID)
		}
	}
	for _, a := range p.ChatMessageAttachment {
		t.Attachments = append(t.Attachments, AttachmentRef{
			ID:            a.ID,
			Filename:      a.Filename,
			ContentType:   a.ContentType,
			NeedsMetadata: true,
		})
	}
	for _, c := range p.CoalescedComments {
		t.CoalescedComments = append(t.CoalescedComments, Comment{AuthorName: c.AuthorName, Content: c.Content})
	}
	if len(p.Repos) == 1 {
		t.RepoURL = p.Repos[0].URL
	}
	t.Kind = taskKind(t)
	// The task-scoped credential is always a Multica access token. Reject a
	// claim whose auth_token is absent or malformed before it can be sent to
	// the server or written to a Secret: a wrong value is a protocol error,
	// not a run to execute. The parsed task is still returned so the claim
	// loop can report the failure for the task's ID.
	if !strings.HasPrefix(p.AuthToken, "mat_") {
		return t, fmt.Errorf("%w: auth_token is not a task token", errClaimRejected)
	}
	return t, nil
}

func taskKind(t Task) string {
	switch {
	case t.IsLeaderTask:
		return KindSquad
	case t.ChatSessionID != "":
		return KindChat
	default:
		return KindIssue
	}
}

// leaderBridgeNote is appended to a squad leader's prompt. A managed session
// has no Multica CLI, so the leader must end its turn with the OUTCOME/REASON
// header and let the bridge deliver the delegation comment and evaluation
// (R23). The grammar and the delivery instructions are identical to the
// upstream bridge note; the provider name is the only substitution.
const leaderBridgeNote = "Squad leader on the Multica Substrate bridge: this session has no Multica CLI. " +
	"Never run `multica` commands; the bridge performs the delegation comment and the " +
	"evaluation record from the Squad Operating Protocol for you. Do not change code or " +
	"open pull requests. End your turn with a final message in exactly this form:\n\n" +
	"OUTCOME: action | no_action | failed\n" +
	"REASON: <one short line>\n" +
	"<the comment body to post on the issue, using the exact mention markdown from the " +
	"Squad Roster; leave it empty for no_action>"

var nonSlug = regexp.MustCompile(`[^a-z0-9]+`)

// branchName derives the branch Multica's GitHub integration links back to the
// issue: the identifier must appear in the branch name. It mirrors the upstream
// prompt convention (lowercased identifier, a slug of the title capped at 40
// characters, cut at a hyphen boundary).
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

// ComposePrompt builds the prompt passed to OpenCode from a claimed Task. It is
// a faithful-but-simple subset of the upstream prompt (extraction §8). When
// t.Prompt is non-empty it is used verbatim (pre-composed by the caller),
// except that a squad prompt always carries the leader bridge note (R23);
// otherwise the prompt is assembled from the populated fields.
func ComposePrompt(t Task) string {
	if t.Prompt != "" {
		if t.Kind == KindSquad {
			return t.Prompt + "\n\n" + leaderBridgeNote
		}
		return t.Prompt
	}
	var b strings.Builder
	writeRun := func() {
		if t.RunID != "" {
			b.WriteString("\nRun: " + t.RunID + "\n")
		}
	}
	switch t.Kind {
	case KindSquad:
		b.WriteString("You lead a Multica squad on the following issue. Follow the Squad Operating Protocol: coordinate, do not do the work yourself.\n")
		writeRun()
	case KindChat:
		b.WriteString("You are chatting with a user of a Multica workspace. Reply directly to their message.\n")
		writeRun()
		if t.ChatMessage != "" {
			b.WriteString("\nUser message:\n" + t.ChatMessage + "\n")
		}
		// Attachment names are not listed here: BuildPromptAttachments adds a
		// sanitized, escaped block that supersedes any raw filename list.
	default:
		b.WriteString("Complete the following Multica issue. Return a final summary including code changes, tests and branch/PR links when available.\n")
		writeRun()
	}
	if t.IssueIdentifier != "" {
		b.WriteString("\nIssue: " + t.IssueIdentifier + "\n")
	}
	if t.IssueTitle != "" {
		b.WriteString(t.IssueTitle + "\n")
	}
	// Remote work must be linkable from the issue: Multica's GitHub integration
	// matches the branch and the PR title to the issue identifier (upstream
	// prompt.go's convention). A squad leader delegates instead of coding.
	if t.Kind != KindSquad && t.IssueIdentifier != "" {
		fmt.Fprintf(&b, "\nWhen you change code, push a new branch named %s (never the default branch), open a pull request whose title starts with %q, and put the pull request link in your final summary. Multica links the pull request to this issue through that identifier.\n",
			branchName(t.IssueIdentifier, t.IssueTitle), t.IssueIdentifier+": ")
	}
	if t.AgentInstructions != "" {
		b.WriteString("\nAgent instructions:\n" + t.AgentInstructions + "\n")
	}
	if t.TriggerCommentContent != "" {
		author := t.TriggerAuthorName
		b.WriteString("\nTriggering comment")
		if author != "" {
			b.WriteString(" by " + author)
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
		if t.Branch != "" {
			b.WriteString("Branch: " + t.Branch + "\n")
		}
	}
	if t.Kind == KindSquad {
		b.WriteString("\n" + leaderBridgeNote + "\n")
	}
	return strings.TrimSpace(b.String())
}

// ErrRevisionMarkerRequired is returned by SetIssueStatus when revisionMarker is
// empty: upstream requires a positive integer for expected_revision.
var ErrRevisionMarkerRequired = errors.New("multica: revision marker required")

// ErrTaskCredentialRequired is returned when a task-scoped operation is called
// with an empty task token (never fall back to the user token).
var ErrTaskCredentialRequired = errors.New("multica: task credential required")

// ErrAttachmentOversize is returned when an attachment exceeds maxAttachmentBytes.
var ErrAttachmentOversize = errors.New("multica: attachment exceeds size limit")

// parseRevision parses the revision marker into a positive int64.
func parseRevision(marker string) (int64, error) {
	marker = strings.TrimSpace(marker)
	if marker == "" {
		return 0, ErrRevisionMarkerRequired
	}
	n, err := strconv.ParseInt(marker, 10, 64)
	if err != nil || n < 1 {
		return 0, ErrRevisionMarkerRequired
	}
	return n, nil
}

// deriveDaemonID builds a stable daemon identity from the workspace ID and
// bridge name, so restarts reuse the same runtime registration.
func deriveDaemonID(workspaceID, bridgeName string) string {
	sum := sha256.Sum256([]byte(workspaceID + "\n" + bridgeName))
	return "multica-substrate-" + hex.EncodeToString(sum[:])[:32]
}
