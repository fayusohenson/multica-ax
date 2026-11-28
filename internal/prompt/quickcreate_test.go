package prompt

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

func TestComposeQuickCreatePrompt(t *testing.T) {
	base := multicaclient.Task{TaskID: "task-1", Kind: multicaclient.KindQuickCreate, WorkspaceID: "ws-1", AgentID: "agent-1",
		QuickCreatePrompt: "the login button is broken"}

	p := compose(base)
	require.Contains(t, p, "User input:\n> the login button is broken")
	require.Contains(t, p, "Run exactly one `multica issue create --output json` invocation")
	require.Contains(t, p, "Do not retry")
	require.Contains(t, p, "`Created <identifier-or-id>: <title>`")
	require.Contains(t, p, "MULTICA_QUICK_CREATE_TASK_ID='task-1' MULTICA_QUICK_CREATE_DEFAULT_ASSIGNEE_TYPE=agent "+
		"MULTICA_QUICK_CREATE_DEFAULT_ASSIGNEE_ID='agent-1' MULTICA_WORKSPACE_ID='ws-1' multica issue create")
	require.Equal(t, 1, strings.Count(p, "MULTICA_QUICK_CREATE_TASK_ID="), "exactly one command")
	require.Contains(t, p, "--assignee-picker")
	require.Contains(t, p, "`MULTICA_WORKSPACE_ID='ws-1' multica agent list --output json`")
	require.Contains(t, p, "- **project**: omit.")
	for _, s := range []string{"Issue ID:", "pull request", "ATTACHMENT_IDS", "--priority", "--due-date", "--parent", "on behalf of the selected squad"} {
		require.NotContains(t, p, s)
	}

	qc := base
	qc.SquadID = "squad-1"
	qc.QuickCreateAttachmentIDs = []string{"att-1", "it's"}
	qc.QuickCreatePriority = "high"
	qc.QuickCreateDueDate = "2026-12-01"
	qc.ProjectID, qc.ProjectTitle = "proj-1", "Web"
	qc.ParentIssueID, qc.ParentIssueIdentifier = "parent-1", "MUL-7"
	qc.QuickCreateSourceContext = json.RawMessage(`{"title":"old"}`)
	qc.WorkspaceID = "ws'; rm -rf /"
	p = compose(qc)
	require.Contains(t, p, "MULTICA_QUICK_CREATE_DEFAULT_ASSIGNEE_TYPE=squad MULTICA_QUICK_CREATE_DEFAULT_ASSIGNEE_ID='squad-1' "+
		`MULTICA_QUICK_CREATE_ATTACHMENT_IDS='["att-1","it'\''s"]' MULTICA_WORKSPACE_ID='ws'\''; rm -rf /' multica issue create`)
	require.Contains(t, p, "on behalf of the selected squad")
	require.Contains(t, p, "`--priority 'high'`")
	require.Contains(t, p, "`--due-date '2026-12-01'`")
	require.Contains(t, p, "`--project 'proj-1'` so the issue lands in project \"Web\"")
	require.Contains(t, p, "`--parent 'parent-1'` so the issue is filed as a sub-issue of MUL-7")
	require.Contains(t, p, "New sub-issue instruction:\n\n> the login button is broken")
	require.Contains(t, p, "```json\n{\"title\":\"old\"}\n```")

	// Claim context outside quick-create's own fields leaves its prompt unchanged.
	withContext := qc
	withContext.AgentName, withContext.WorkspaceContext, withContext.ProjectDescription = "Coder", "Be kind.", "The web app"
	withContext.ProjectWorkflow, withContext.RequestingUserName, withContext.InitiatorName = "flow", "Ada", "Bot"
	withContext.ParentIssue = &multicaclient.ParentIssue{ID: "pi", Title: "Epic"}
	withContext.TriggerCommentID, withContext.TriggerAuthorType = "tc-1", "agent"
	require.Equal(t, p, compose(withContext))

	// The fence outgrows any backtick run in the context.
	qc.QuickCreateSourceContext = json.RawMessage("{\"t\":\"```\\n# injected\"}")
	require.Contains(t, compose(qc), "````json\n{\"t\":\"```\\n# injected\"}\n````")
}
