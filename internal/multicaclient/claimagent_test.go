package multicaclient

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// A claim carrying custom_env or custom_args is rejected with the egress-rule
// guidance, not silently ignored: the server no longer rejects per-agent
// overrides for a custom provider, so the bridge is the honesty boundary.
func TestParseClaim_RejectsCustomEnvAndArgs(t *testing.T) {
	payload := `{"task":{"id":"run-1","task_id":"t1","workspace_id":"ws","auth_token":"mat_x",
		"agent":{"id":"agent-1","instructions":"","custom_env":{"KEY":"value"}}}}`
	task, err := parseClaim([]byte(payload))
	require.ErrorIs(t, err, errClaimRejected)
	require.Contains(t, err.Error(), "custom_env/custom_args")
	require.Contains(t, err.Error(), "egress rules")
	require.Equal(t, "t1", task.TaskID, "the parsed task still carries the routing id")

	payload = `{"task":{"id":"run-1","task_id":"t1","workspace_id":"ws","auth_token":"mat_x",
		"agent":{"id":"agent-1","custom_args":["--flag"]}}}`
	_, err = parseClaim([]byte(payload))
	require.ErrorIs(t, err, errClaimRejected)
}

// A claim without overrides parses and carries the agent's per-agent
// configuration: model, skills and MCP config.
func TestParseClaim_AgentFields(t *testing.T) {
	payload := `{"task":{"id":"run-1","task_id":"t1","workspace_id":"ws","auth_token":"mat_x",
		"agent":{"id":"agent-1",
			"model":"litellm/z-ai/glm-5.3-flash",
			"skills":[{"id":"s1","source":"workspace","name":"review","hash":"h1","size_bytes":7,"content":"# Review"}],
			"skill_refs":[{"id":"s2","source":"workspace","name":"big","hash":"h2","size_bytes":100}],
			"mcp_config":{"mcpServers":{"search":{"url":"https://mcp.example.com/v1"}}}}}}`
	task, err := parseClaim([]byte(payload))
	require.NoError(t, err)
	require.Equal(t, "litellm/z-ai/glm-5.3-flash", task.AgentModel)
	require.Len(t, task.AgentSkills, 1)
	require.Equal(t, "# Review", task.AgentSkills[0].Content)
	require.Len(t, task.AgentSkillRefs, 1)
	require.Equal(t, "h2", task.AgentSkillRefs[0].Hash)
	require.NotEmpty(t, task.AgentMCPConfig)
}

func TestParseClaim_MissingFieldsStayZero(t *testing.T) {
	payload := `{"task":{"id":"run-1","task_id":"t1","workspace_id":"ws","auth_token":"mat_x",
		"agent":{"id":"agent-1"}}}`
	task, err := parseClaim([]byte(payload))
	require.NoError(t, err)
	require.Empty(t, task.AgentModel)
	require.Empty(t, task.AgentSkills)
	require.Empty(t, task.AgentSkillRefs)
	require.Empty(t, task.AgentCustomEnv)
	require.Empty(t, task.AgentCustomArgs)
	require.Empty(t, task.AgentMCPConfig)
}

// A SQL-NULL mcp_config serializes as null in the claim. Go's json package
// decodes null into an EMPTY RawMessage, which cannot re-marshal, so an
// unnormalized value would fail every later json.Marshal of the task and
// kill the claim for agents without MCP configuration. Null (and absent)
// must decode to nil.
func TestParseClaim_NullMCPConfigStaysMarshalable(t *testing.T) {
	payload := `{"task":{"id":"run-1","task_id":"t1","workspace_id":"ws","auth_token":"mat_x",
		"agent":{"id":"agent-1","mcp_config":null}}}`
	task, err := parseClaim([]byte(payload))
	require.NoError(t, err)
	require.Nil(t, task.AgentMCPConfig)

	// The claim round-trips: the orchestrator marshals the task into the
	// journal payload before any durable write.
	_, err = json.Marshal(task)
	require.NoError(t, err)
}

func TestHeartbeatAckPendingModelList(t *testing.T) {
	fx := newFixture(t)
	fx.pendingModelListID = "req-9"
	c := New(testConfig(fx.url()), http.DefaultClient)
	cli := c.(*client)
	cli.runtimeID = "rt-123"

	ack, err := cli.Heartbeat(context.Background())
	require.NoError(t, err)
	require.NotNil(t, ack.PendingModelList)
	require.Equal(t, "req-9", ack.PendingModelList.ID)
	require.False(t, ack.RuntimeGone)

	fx.runtimeGone = true
	ack, err = cli.Heartbeat(context.Background())
	require.NoError(t, err)
	require.True(t, ack.RuntimeGone)
}

func TestReportModelList(t *testing.T) {
	fx := newFixture(t)
	c := New(testConfig(fx.url()), http.DefaultClient)

	require.NoError(t, c.ReportModelList(context.Background(), "rt-123", "req-1",
		[]ModelEntry{{ID: "litellm/z-ai/glm-5.3-flash", Label: "GLM", Default: true}}, true, ""))
	require.Len(t, fx.modelReports, 1)
	report := fx.modelReports[0]
	require.Equal(t, "completed", report["status"])
	require.True(t, report["supported"].(bool))
	models := report["models"].([]any)
	require.Len(t, models, 1)
	require.Equal(t, "litellm/z-ai/glm-5.3-flash", models[0].(map[string]any)["id"])
	require.Equal(t, true, models[0].(map[string]any)["default"])

	require.NoError(t, c.ReportModelList(context.Background(), "rt-123", "req-2", nil, false, "no agent"))
	require.Equal(t, "failed", fx.modelReports[1]["status"])
	require.Equal(t, "no agent", fx.modelReports[1]["error"])
}

func TestResolveSkillBundle(t *testing.T) {
	fx := newFixture(t)
	fx.skillBundles = map[string]map[string]any{
		"s1": {"id": "s1", "source": "workspace", "name": "review", "hash": "h1",
			"content": "# Review", "files": []any{map[string]any{"path": "a.txt", "content": "x", "sha256": "deadbeef"}}},
	}
	c := New(testConfig(fx.url()), http.DefaultClient)

	skill, err := c.ResolveSkillBundle(context.Background(),
		Task{TaskID: "task-1", RuntimeID: "rt-123", AuthToken: "mat_x"},
		SkillRef{ID: "s1", Source: "workspace", Name: "review", Hash: "h1"})
	require.NoError(t, err)
	require.Equal(t, "# Review", skill.Content)
	require.Len(t, skill.Files, 1)
	require.Equal(t, "a.txt", skill.Files[0].Path)

	require.Len(t, fx.skillResolveRequests, 1)
	resolveSkills := fx.skillResolveRequests[0]["skills"].([]map[string]any)
	require.Equal(t, "s1", resolveSkills[0]["id"])

	// A missing bundle is an error.
	_, err = c.ResolveSkillBundle(context.Background(),
		Task{TaskID: "task-1", RuntimeID: "rt-123"},
		SkillRef{ID: "gone", Source: "workspace"})
	require.Error(t, err)
}
