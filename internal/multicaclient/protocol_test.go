package multicaclient

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	qcAgent     = "00000000-0000-4000-8000-00000000000a"
	qcWorkspace = "00000000-0000-4000-8000-00000000000b"
	qcIDs       = `"agent_id":"` + qcAgent + `","workspace_id":"` + qcWorkspace + `",`

	docID     = "00000000-0000-4000-8000-0000000000d0"
	docThread = "00000000-0000-4000-8000-0000000000d1"
	docIDs    = `"doc_id":"` + docID + `","doc_thread_id":"` + docThread + `",`
	wakeIssue = "00000000-0000-4000-8000-0000000000e0"
	wakeID    = "00000000-0000-4000-8000-0000000000e1"
)

func TestParseClaimKind(t *testing.T) {
	for _, tc := range []struct {
		fields, want string
	}{
		{`"issue_id":"i","is_leader_task":true`, KindSquad},
		{`"chat_session_id":"c"`, KindChat},
		{`"issue_id":"i"`, KindIssue},
		// A quick-create claim has no issue_id and must never become an issue run.
		{qcIDs + `"quick_create_prompt":"file a bug"`, KindQuickCreate},
		{qcIDs + `"quick_create_prompt":"file a bug","squad_id":"00000000-0000-4000-8000-00000000000c"`, KindQuickCreate},
		{`"autopilot_run_id":"ar1"`, KindAutopilot},
		{docIDs + `"x":1`, KindDoc},
		{`"issue_id":"` + wakeIssue + `","wakeup_id":"` + wakeID + `"`, KindIssue},
		// The leader flag wins; then chat, autopilot and doc in upstream order.
		{`"chat_session_id":"c","is_leader_task":true`, KindSquad},
		{`"chat_session_id":"c","autopilot_run_id":"ar1"`, KindChat},
		{docIDs + `"autopilot_run_id":"ar1"`, KindAutopilot},
		{`"autopilot_run_id":"ar1","issue_id":"i"`, KindIssue},
	} {
		task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x",` + tc.fields + `}}`))
		require.NoError(t, err)
		require.Equal(t, tc.want, task.Kind, tc.fields)
	}

	task, err := parseClaim([]byte(`{"task":null}`))
	require.NoError(t, err)
	require.Equal(t, Task{}, task)
}

// Unsupported features count as present by value, whatever their JSON shape.
func TestParseClaimUnsupportedFeaturePresence(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  bool
	}{
		{`null`, false},
		{`[]`, false},
		{` {} `, false},
		{`[{"name":"h"}]`, true},
		{`{"m":{"url":"https://mcp.example"}}`, true},
	} {
		task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","issue_id":"i",` +
			`"plugin_hook_tools":` + tc.value + `,"remote_mcp_connections":` + tc.value + `}}`))
		require.NoError(t, err)
		require.Equal(t, tc.want, task.PluginHookTools, tc.value)
		require.Equal(t, tc.want, task.RemoteMCPConnections, tc.value)

		task, err = parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","issue_id":"i",` +
			`"agent":{"id":"a","custom_env":` + tc.value + `,"custom_args":` + tc.value + `}}}`))
		require.NoError(t, err)
		require.Equal(t, tc.want, task.CustomEnv, tc.value)
		require.Equal(t, tc.want, task.CustomArgs, tc.value)
	}
	task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","issue_id":"i"}}`))
	require.NoError(t, err)
	require.False(t, task.PluginHookTools)
	require.False(t, task.RemoteMCPConnections)
	require.False(t, task.CustomEnv)
	require.False(t, task.CustomArgs)
}

// Custom env and args no longer reject the claim, and their values are never
// kept on the task, so they cannot reach the journal, logs or notices.
func TestParseClaimCustomEnvArgsKeepsNoValues(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","issue_id":"i",` +
		`"agent":{"id":"a","custom_env":{"KEY":"sk-env-secret"},"custom_args":["--token=sk-arg-secret"]}}}`))
	require.NoError(t, err)
	require.True(t, task.CustomEnv)
	require.True(t, task.CustomArgs)
	encoded, err := json.Marshal(task)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "sk-env-secret")
	require.NotContains(t, string(encoded), "sk-arg-secret")
}

func TestParseClaimPopulatesFields(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{
		"id":"t1","agent_id":"a","workspace_id":"ws-1","runtime_id":"rt-1",
		"kind":"comment","dispatched_at":"2026-11-25T10:00:00.123456789Z",
		"issue_id":"i1","issue_identifier":"MUL-1","issue_title":"Title","issue_status":"todo","issue_assignee_type":"agent","issue_assignee_id":"a",
		"auth_token":"mat_x","prior_session_id":"sess-prev",
		"trigger_comment_id":"tc-1","trigger_comment_content":"do it","trigger_author_name":"Ada",
		"coalesced_comments":[{"author_name":"Bob","content":"also do that"}],
		"handoff_note":"continue from prior",
		"chat_message_attachments":[{"id":"att-1","filename":"a.png","content_type":"image/png"}],
		"repos":[{"url":"https://github.com/x/y","ref":"main","description":"repo"}],
		"plugin_hook_tools":[{"name":"h"},{"name":"i"}],"remote_mcp_connections":[{"id":"m"}],
		"agent":{"id":"a","instructions":"be thorough","model":" litellm/glm ",
			"thinking_level":"high","service_tier":"priority","custom_env":{"K":"v"},"custom_args":["--x"],
			"skills":[{"id":"s1","source":"workspace","name":"review","hash":"h1","size_bytes":7,"content":"# Review"}],
			"skill_refs":[{"id":"s2","source":"workspace","name":"big","hash":"h2","size_bytes":100,"files":[{"path":"f","sha256":"d"}]}],
			"mcp_config":{"mcpServers":{}}}
	}}`))
	require.NoError(t, err)
	require.Equal(t, Task{
		TaskID:                "t1",
		DispatchedAt:          "2026-11-25T10:00:00.123456789Z",
		RuntimeID:             "rt-1",
		WorkspaceID:           "ws-1",
		AgentID:               "a",
		Kind:                  KindIssue,
		IssueID:               "i1",
		IssueIdentifier:       "MUL-1",
		IssueTitle:            "Title",
		IssueStatus:           "todo",
		IssueAssigneeType:     "agent",
		IssueAssigneeID:       "a",
		PriorSessionID:        "sess-prev",
		Repos:                 []Repo{{URL: "https://github.com/x/y", Ref: "main", Name: "y", Description: "repo"}},
		Attachments:           []AttachmentRef{{ID: "att-1", Filename: "a.png", ContentType: "image/png"}},
		AuthToken:             "mat_x",
		AgentInstructions:     "be thorough",
		AgentModel:            "litellm/glm",
		AgentSkills:           []Skill{{ID: "s1", Source: "workspace", Name: "review", Hash: "h1", SizeBytes: 7, Content: "# Review"}},
		AgentSkillRefs:        []SkillRef{{ID: "s2", Source: "workspace", Name: "big", Hash: "h2", SizeBytes: 100}},
		AgentMCPConfig:        json.RawMessage(`{"mcpServers":{}}`),
		PluginHookTools:       true,
		RemoteMCPConnections:  true,
		CustomEnv:             true,
		CustomArgs:            true,
		ThinkingLevel:         "high",
		ServiceTier:           "priority",
		TriggerCommentID:      "tc-1",
		TriggerCommentContent: "do it",
		TriggerAuthorName:     "Ada",
		CoalescedComments:     []Comment{{AuthorName: "Bob", Content: "also do that"}},
		HandoffNote:           "continue from prior",
	}, task)
}

func TestParseClaimContext(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","issue_id":"i1",
		"agent":{"id":"a","name":"Coder"},
		"workspace_context":"Be kind.\n","project_id":"p1","project_title":"Web","project_description":"The web app",
		"project_workflow":{"brief":"todo -> doing -> done","status_map":true},
		"parent_issue":{"id":"pi-1","identifier":"MUL-7","title":"Epic","status":"in_progress"},
		"issue_statuses":[{"key":"todo","name":"To do","category":"unstarted","description":"not started"}],
		"issue_statuses_omitted":3,
		"requesting_user_name":"Ada","initiator_name":"Bot","initiator_type":"agent",
		"trigger_author_type":"agent",
		"coalesced_comments":[{"id":"c1","thread_id":"th1","author_name":"Bob","author_type":"member","content":"hi"}],
		"squad_name":"Core","chat_channel_type":"slack"
	}}`))
	require.NoError(t, err)
	require.Equal(t, "Coder", task.AgentName)
	require.Equal(t, "Be kind.\n", task.WorkspaceContext)
	require.Equal(t, "p1", task.ProjectID)
	require.Equal(t, "Web", task.ProjectTitle)
	require.Equal(t, "The web app", task.ProjectDescription)
	require.Equal(t, "todo -> doing -> done", task.ProjectWorkflow)
	require.Equal(t, &ParentIssue{ID: "pi-1", Identifier: "MUL-7", Title: "Epic", Status: "in_progress"}, task.ParentIssue)
	require.Equal(t, []IssueStatus{{Key: "todo", Name: "To do", Category: "unstarted", Description: "not started"}}, task.IssueStatuses)
	require.Equal(t, 3, task.IssueStatusesOmitted)
	require.Equal(t, "Ada", task.RequestingUserName)
	require.Equal(t, "Bot", task.InitiatorName)
	require.Equal(t, "agent", task.InitiatorType)
	require.Equal(t, "agent", task.TriggerAuthorType)
	require.Equal(t, []Comment{{ID: "c1", ThreadID: "th1", AuthorName: "Bob", AuthorType: "member", Content: "hi"}}, task.CoalescedComments)
	require.Equal(t, "Core", task.SquadName)
	require.Equal(t, "slack", task.ChatChannelType)

	task, err = parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","project_workflow":null,"parent_issue":null}}`))
	require.NoError(t, err)
	require.Empty(t, task.ProjectWorkflow)
	require.Nil(t, task.ParentIssue)
}

func TestParseClaimRepos(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","repos":[
		{"url":"https://github.com/acme/api.git","ref":"develop"},
		{"url":""},
		{"url":"https://gitlab.com/acme/web/"}
	]}}`))
	require.NoError(t, err)
	require.Equal(t, []Repo{
		{URL: "https://github.com/acme/api.git", Ref: "develop", Name: "api"},
		{URL: "https://gitlab.com/acme/web/", Name: "web"},
	}, task.Repos)

	// One repository is cloned at the workspace root, so its name is unused.
	task, err = parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","repos":[{"url":"https://github.com"}]}}`))
	require.NoError(t, err)
	require.Len(t, task.Repos, 1)
}

// Repositories sharing a directory name are told apart by their owner, then
// by a number; one without a usable name is left unnamed for the run to skip.
func TestParseClaimReposDisambiguatesNames(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","repos":[
		{"url":"https://github.com/org1/app.git"},
		{"url":"https://gitlab.com/org2/app"},
		{"url":"https://example.com/org2/app"},
		{"url":"https://example.com/app"},
		{"url":"https://github.com/org1/org2-app-2"},
		{"url":"https://github.com/.."},
		{"url":"https://github.com/acme/web"},
		{"url":"https://github.com/acme/.github"}
	]}}`))
	require.NoError(t, err)
	var names []string
	for _, r := range task.Repos {
		names = append(names, r.Name)
	}
	require.Equal(t, []string{"org1-app", "org2-app", "org2-app-3", "app", "org2-app-2", "", "web", ".github"}, names)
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
		{"missing token", `"auth_token":""`, "not a task token"},
		{"foreign token", `"auth_token":"ghp_not-a-task-token"`, "not a task token"},
		{"token not prefixed", `"auth_token":"bearer mat_x"`, "not a task token"},
		{"doc without thread", `"auth_token":"mat_x","doc_id":"` + docID + `"`, "no doc_thread_id"},
		{"malformed doc id", `"auth_token":"mat_x","doc_id":"d; rm -rf /","doc_thread_id":"` + docThread + `"`, "doc_id is not a UUID"},
		{"malformed autopilot id", `"auth_token":"mat_x","autopilot_run_id":"ar1","autopilot_id":"a b"`, "autopilot_id is not a UUID"},
		{"malformed wakeup id", `"auth_token":"mat_x","issue_id":"` + wakeIssue + `","wakeup_id":"w1"`, "wakeup_id is not a UUID"},
		{"wakeup without issue id", `"auth_token":"mat_x","wakeup_id":"` + wakeID + `"`, "wakeup claim has no issue_id"},
		{"wakeup with malformed issue id", `"auth_token":"mat_x","issue_id":"i1","wakeup_id":"` + wakeID + `"`, "issue_id is not a UUID"},
		{"wakeup with malformed trigger comment", `"auth_token":"mat_x","issue_id":"` + wakeIssue + `","wakeup_id":"` + wakeID + `","trigger_comment_id":"tc-1"`, "trigger_comment_id is not a UUID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, err := parseClaim([]byte(`{"task":{"id":"t1",` + tc.payload + `}}`))
			require.ErrorIs(t, err, errClaimRejected)
			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, "t1", task.TaskID, "a rejected task still carries its routing ID")
		})
	}
}

func TestParseClaimAutopilotDocWakeup(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x",
		"autopilot_run_id":"ar1","autopilot_id":"00000000-0000-4000-8000-0000000000a1","autopilot_title":"Nightly",
		"autopilot_description":"Triage","autopilot_source":"webhook","autopilot_trigger_payload":{"k":"v"}
	}}`))
	require.NoError(t, err)
	require.Equal(t, KindAutopilot, task.Kind)
	require.Equal(t, "ar1", task.AutopilotRunID)
	require.Equal(t, "00000000-0000-4000-8000-0000000000a1", task.AutopilotID)
	require.Equal(t, "Nightly", task.AutopilotTitle)
	require.Equal(t, "Triage", task.AutopilotDescription)
	require.Equal(t, "webhook", task.AutopilotSource)
	require.JSONEq(t, `{"k":"v"}`, string(task.AutopilotTriggerPayload))

	task, err = parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","autopilot_run_id":"ar1","autopilot_trigger_payload":null}}`))
	require.NoError(t, err)
	require.Nil(t, task.AutopilotTriggerPayload)
	_, err = json.Marshal(task)
	require.NoError(t, err)

	task, err = parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x",` + docIDs + `
		"doc_comment_id":"dc1","doc_title":"Spec","doc_thread_quote":"the text",
		"doc_comment_content":"fix this","doc_comment_author_name":"Ada"
	}}`))
	require.NoError(t, err)
	require.Equal(t, KindDoc, task.Kind)
	require.Equal(t, docID, task.DocID)
	require.Equal(t, docThread, task.DocThreadID)
	require.Equal(t, "dc1", task.DocCommentID)
	require.Equal(t, "Spec", task.DocTitle)
	require.Equal(t, "the text", task.DocThreadQuote)
	require.Equal(t, "fix this", task.DocCommentContent)
	require.Equal(t, "Ada", task.DocCommentAuthorName)

	task, err = parseClaim([]byte(`{"task":{"id":"t1","auth_token":"mat_x","issue_id":"` + wakeIssue + `",
		"wakeup_id":"` + wakeID + `","wakeup_system_rule":"child_done","wakeup_joined":"also check CI"
	}}`))
	require.NoError(t, err)
	require.Equal(t, KindIssue, task.Kind)
	require.Equal(t, wakeID, task.WakeupID)
	require.Equal(t, "child_done", task.WakeupSystemRule)
	require.Equal(t, "also check CI", task.WakeupJoined)
}

func TestParseClaimInvalidJSON(t *testing.T) {
	_, err := parseClaim([]byte(`{`))
	require.Error(t, err)
	_, err = parseClaim([]byte(`{"task":"x"}`))
	require.Error(t, err)
	require.NotErrorIs(t, err, errClaimRejected)
}

func TestParseClaimQuickCreate(t *testing.T) {
	task, err := parseClaim([]byte(`{"task":{
		"id":"t1",` + qcIDs + `"auth_token":"mat_x",
		"quick_create_prompt":"file a bug","quick_create_priority":"high","quick_create_due_date":"2026-12-01",
		"quick_create_attachment_ids":["att-1"],"quick_create_source_context":{"k":"v"},
		"project_id":"00000000-0000-4000-8000-0000000000d1","project_title":"Proj",
		"parent_issue_id":"00000000-0000-4000-8000-0000000000e1","parent_issue_identifier":"MUL-7",
		"squad_id":"00000000-0000-4000-8000-0000000000f1"
	}}`))
	require.NoError(t, err)
	require.Equal(t, KindQuickCreate, task.Kind)
	require.Empty(t, task.IssueID)
	require.Equal(t, "file a bug", task.QuickCreatePrompt)
	require.Equal(t, "high", task.QuickCreatePriority)
	require.Equal(t, "2026-12-01", task.QuickCreateDueDate)
	require.Equal(t, []string{"att-1"}, task.QuickCreateAttachmentIDs)
	require.JSONEq(t, `{"k":"v"}`, string(task.QuickCreateSourceContext))
	require.Equal(t, "00000000-0000-4000-8000-0000000000d1", task.ProjectID)
	require.Equal(t, "Proj", task.ProjectTitle)
	require.Equal(t, "00000000-0000-4000-8000-0000000000e1", task.ParentIssueID)
	require.Equal(t, "MUL-7", task.ParentIssueIdentifier)
	require.Equal(t, "00000000-0000-4000-8000-0000000000f1", task.SquadID)

	// A null source context must stay marshalable for the journal payload.
	task, err = parseClaim([]byte(`{"task":{"id":"t1",` + qcIDs + `"auth_token":"mat_x","quick_create_prompt":"x","quick_create_source_context":null}}`))
	require.NoError(t, err)
	require.Nil(t, task.QuickCreateSourceContext)
	_, err = json.Marshal(task)
	require.NoError(t, err)
}

// Quick-create fields the prompt interpolates must have Multica's formats.
func TestParseClaimRejectsInvalidQuickCreate(t *testing.T) {
	for _, field := range []string{
		`"agent_id":"a\n# injected"`,
		`"workspace_id":""`,
		`"project_id":"p1"`,
		`"parent_issue_id":"x"`,
		`"squad_id":"sq"`,
		`"quick_create_priority":"high; rm"`,
		`"quick_create_due_date":"tomorrow"`,
		`"parent_issue_identifier":"MUL-7` + "`" + `"`,
	} {
		task, err := parseClaim([]byte(`{"task":{"id":"t1",` + qcIDs + `"auth_token":"mat_x","quick_create_prompt":"x",` + field + `}}`))
		require.ErrorIs(t, err, errClaimRejected, field)
		require.Equal(t, "t1", task.TaskID, field)
	}
}
