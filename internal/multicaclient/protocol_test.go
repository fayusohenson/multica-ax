package multicaclient

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseClaimKind(t *testing.T) {
	for _, tc := range []struct {
		fields, want string
	}{
		{`"issue_id":"i","is_leader_task":true`, KindSquad},
		{`"chat_session_id":"c"`, KindChat},
		{`"issue_id":"i"`, KindIssue},
	} {
		task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x",` + tc.fields + `}}`))
		require.NoError(t, err)
		require.Equal(t, tc.want, task.Kind, tc.fields)
	}

	task, err := parseClaim([]byte(`{"task":null}`))
	require.NoError(t, err)
	require.Equal(t, Task{}, task)
}

func TestParseClaimPopulatesFields(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{
		"id":"t1","agent_id":"a","workspace_id":"ws-1","runtime_id":"rt-1",
		"issue_id":"i1","issue_identifier":"MUL-1","issue_title":"Title","issue_status":"todo",
		"auth_token":"mat_x","prior_session_id":"sess-prev",
		"trigger_comment_id":"tc-1","trigger_comment_content":"do it","trigger_author_name":"Ada",
		"coalesced_comments":[{"author_name":"Bob","content":"also do that"}],
		"handoff_note":"continue from prior",
		"chat_message_attachments":[{"id":"att-1","filename":"a.png","content_type":"image/png"}],
		"repos":[{"url":"https://github.com/x/y","description":"repo"}],
		"agent":{"id":"a","instructions":"be thorough","model":" litellm/glm ",
			"skills":[{"id":"s1","source":"workspace","name":"review","hash":"h1","size_bytes":7,"content":"# Review"}],
			"skill_refs":[{"id":"s2","source":"workspace","name":"big","hash":"h2","size_bytes":100,"files":[{"path":"f","sha256":"d"}]}],
			"mcp_config":{"mcpServers":{}}}
	}}`))
	require.NoError(t, err)
	require.Equal(t, Task{
		// Without task_id, `id` is both the run ID and the routing key.
		RunID:                 "t1",
		TaskID:                "t1",
		RuntimeID:             "rt-1",
		WorkspaceID:           "ws-1",
		AgentID:               "a",
		Kind:                  KindIssue,
		IssueID:               "i1",
		IssueIdentifier:       "MUL-1",
		IssueTitle:            "Title",
		IssueStatus:           "todo",
		PriorSessionID:        "sess-prev",
		RepoURL:               "https://github.com/x/y",
		Attachments:           []AttachmentRef{{ID: "att-1", Filename: "a.png", ContentType: "image/png", NeedsMetadata: true}},
		AuthToken:             "mat_x",
		AgentInstructions:     "be thorough",
		AgentModel:            "litellm/glm",
		AgentSkills:           []Skill{{ID: "s1", Source: "workspace", Name: "review", Hash: "h1", SizeBytes: 7, Content: "# Review"}},
		AgentSkillRefs:        []SkillRef{{ID: "s2", Source: "workspace", Name: "big", Hash: "h2", SizeBytes: 100, Files: []SkillFileRef{{Path: "f", SHA256: "d"}}}},
		AgentMCPConfig:        json.RawMessage(`{"mcpServers":{}}`),
		TriggerCommentID:      "tc-1",
		TriggerCommentContent: "do it",
		TriggerAuthorName:     "Ada",
		CoalescedComments:     []Comment{{AuthorName: "Bob", Content: "also do that"}},
		HandoffNote:           "continue from prior",
	}, task)
}

func TestParseClaimTaskIDField(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"run-1","task_id":"task-9","auth_token":"mat_x"}}`))
	require.NoError(t, err)
	require.Equal(t, "run-1", task.RunID)
	require.Equal(t, "task-9", task.TaskID)
}

// A SQL-NULL mcp_config arrives as null; it must decode to nil, or every later
// json.Marshal of the task fails.
func TestParseClaimNullMCPConfigStaysMarshalable(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"run-1","auth_token":"mat_x","agent":{"id":"agent-1","mcp_config":null}}}`))
	require.NoError(t, err)
	require.Nil(t, task.AgentMCPConfig)
	_, err = json.Marshal(task)
	require.NoError(t, err)
}

func TestParseClaimRejects(t *testing.T) {
	for _, tc := range []struct {
		name, payload, wantErr string
	}{
		{"custom env", `"auth_token":"mat_x","agent":{"id":"agent-1","custom_env":{"KEY":"value"}}`, "egress rules"},
		{"custom args", `"auth_token":"mat_x","agent":{"id":"agent-1","custom_args":["--flag"]}`, "custom_env/custom_args"},
		{"missing token", `"auth_token":""`, "not a task token"},
		{"foreign token", `"auth_token":"ghp_not-a-task-token"`, "not a task token"},
		{"token not prefixed", `"auth_token":"bearer mat_x"`, "not a task token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, err := parseClaim([]byte(`{"task":{"id":"run-1","task_id":"t1",` + tc.payload + `}}`))
			require.ErrorIs(t, err, errClaimRejected)
			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, "t1", task.TaskID, "a rejected task still carries its routing ID")
		})
	}
}

func TestParseClaimInvalidJSON(t *testing.T) {
	_, err := parseClaim([]byte(`{`))
	require.Error(t, err)
	_, err = parseClaim([]byte(`{"task":"x"}`))
	require.Error(t, err)
	require.NotErrorIs(t, err, errClaimRejected)
}

func TestBranchName(t *testing.T) {
	for _, tc := range []struct{ identifier, title, want string }{
		{"MUL-42", "Fix the login bug", "multica/mul-42-fix-the-login-bug"},
		{"MUL-7", "Fix: Login → SSO!", "multica/mul-7-fix-login-sso"},
		{"MUL-7", "修复登录", "multica/mul-7"},
		{"MUL-7", strings.Repeat("long title ", 10), "multica/mul-7-long-title-long-title-long-title-long"},
		{"MUL-7", strings.Repeat("x", 50), "multica/mul-7-" + strings.Repeat("x", 40)},
	} {
		require.Equal(t, tc.want, branchName(tc.identifier, tc.title))
	}
}

func TestComposePrompt(t *testing.T) {
	leaderNote := []string{"OUTCOME: action | no_action | failed", "REASON:", "no Multica CLI"}
	branchConvention := []string{"multica/mul-42-fix-the-login-bug", `"MUL-42: "`, "never the default branch"}
	for _, tc := range []struct {
		name    string
		task    Task
		want    []string
		notWant []string
	}{
		{
			name: "issue",
			task: Task{RunID: "run-1", Kind: KindIssue, IssueIdentifier: "MUL-42", IssueTitle: "Fix the login bug",
				TriggerCommentContent: "please", TriggerAuthorName: "Ada"},
			want:    append([]string{"\nRun: run-1\n", "Triggering comment by Ada:\nplease"}, branchConvention...),
			notWant: leaderNote,
		},
		{
			name: "squad",
			task: Task{RunID: "run-3", Kind: KindSquad, IssueIdentifier: "MUL-42", IssueTitle: "Fix the login bug"},
			want: append([]string{"\nRun: run-3\n", "Never run `multica` commands",
				"Do not change code or open pull requests"}, leaderNote...),
			notWant: []string{"pull request whose title starts with"},
		},
		{
			// Attachment names are left to the orchestrator's sanitized block.
			name: "chat",
			task: Task{RunID: "run-2", Kind: KindChat, ChatMessage: "hello",
				Attachments: []AttachmentRef{{ID: "pdf", Filename: "evil`](https://evil.example)\nsecond-line.pdf"}}},
			want:    []string{"\nRun: run-2\n", "User message:\nhello"},
			notWant: append([]string{"evil.example", "second-line", "pull request"}, leaderNote...),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := ComposePrompt(tc.task)
			for _, s := range tc.want {
				require.Contains(t, p, s)
			}
			for _, s := range tc.notWant {
				require.NotContains(t, p, s)
			}
		})
	}
}
