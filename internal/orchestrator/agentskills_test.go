package orchestrator

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
	"github.com/fayusohenson/multica-substrate/internal/provider"
)

// materializeTask returns a task carrying agent skills and MCP config.
func materializeTask() multicaclient.Task {
	task := issueTask()
	task.RepoURL = ""
	task.Branch = ""
	return task
}

// withMCPProfile is testConfig with an MCP allowlist on the default profile,
// so a configured server passes the filter.
func withMCPProfile() config.Config {
	cfg := testConfig()
	p := cfg.Profiles["default"]
	p.MCPHosts = []string{"mcp.example.com"}
	cfg.Profiles["default"] = p
	return cfg
}

// mcpProfile is the allowlisted profile used by materialization tests.
func mcpProfile() config.Profile {
	return withMCPProfile().Profiles["default"]
}

// materializedConfig reads back the written opencode.json from the fake
// session and decodes the owned keys.
func materializedConfig(t *testing.T, sess *fakeSession) (mcp map[string]json.RawMessage, skills []string) {
	t.Helper()
	data, ok := sess.writtenFile("opencode.json")
	require.True(t, ok, "opencode.json must be written")
	var written struct {
		MCP    map[string]json.RawMessage `json:"mcp"`
		Skills []string                   `json:"skills"`
	}
	require.NoError(t, json.Unmarshal(data, &written))
	return written.MCP, written.Skills
}

// A claim's skills and MCP servers are materialized into the workspace and
// pointed at by the owned config keys.
func TestMaterializeAgentConfig_WritesSkillsAndMCP(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	task.AgentSkills = []multicaclient.Skill{{
		ID: "s1", Source: "workspace", Name: "review", Content: "---\nname: review\n---\nBody",
		Files: []multicaclient.SkillFile{{Path: "scripts/run.sh", Content: "echo"}},
	}}
	task.AgentMCPConfig = []byte(`{"mcpServers":{"search":{"url":"https://mcp.example.com/v1","headers":{"X-K":"v"}}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Empty(t, notices)

	mcp, skills := materializedConfig(t, h.prov.sess)
	require.Len(t, mcp, 1)
	require.Contains(t, string(mcp["search"]), `"https://mcp.example.com/v1"`)
	require.Contains(t, string(mcp["search"]), `"type":"remote"`)
	// The rotating per-run directory plus the image-baked skills directory.
	require.Equal(t, []string{skills[0], bakedSkillsDir}, skills)

	skill, ok := h.prov.sess.writtenFile(skills[0] + "/review/SKILL.md")
	require.True(t, ok)
	require.Contains(t, string(skill), "name: review")
	_, ok = h.prov.sess.writtenFile(skills[0] + "/review/scripts/run.sh")
	require.True(t, ok)

	manifest, ok := h.prov.sess.writtenFile(skills[0] + "/.multica-manifest.json")
	require.True(t, ok)
	require.Contains(t, string(manifest), "review")
}

// Hash-only skill refs are downloaded before materialization; a resolve
// failure is a notice, not a failed run.
func TestMaterializeAgentConfig_ResolvesSkillRefs(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	task.AgentSkillRefs = []multicaclient.SkillRef{
		{ID: "s1", Source: "workspace", Name: "resolved", Hash: "h", SizeBytes: 5},
		{ID: "s2", Source: "workspace", Name: "missing", Hash: "h", SizeBytes: 5},
	}
	h.mc.skillBundles = map[string]multicaclient.Skill{"s1": {ID: "s1", Source: "workspace", Name: "resolved", Content: "hi"}}

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], `skill "missing" skipped`)

	_, skills := materializedConfig(t, h.prov.sess)
	_, ok := h.prov.sess.writtenFile(skills[0] + "/resolved/SKILL.md")
	require.True(t, ok)
}

// MCP servers are filtered by the profile's allowlist; drops are surfaced as
// notices that reach the run prompt.
func TestMaterializeAgentConfig_FiltersMCPServers(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{
		"allowed":{"url":"https://mcp.example.com/v1"},
		"unknown":{"url":"https://elsewhere.example.com/v1"},
		"local":{"command":["npx","thing"]}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Len(t, notices, 2)

	data, ok := h.prov.sess.writtenFile("opencode.json")
	require.True(t, ok)
	require.Contains(t, string(data), "mcp.example.com")
	require.NotContains(t, string(data), "elsewhere.example.com")
	require.NotContains(t, string(data), `"npx"`)

	// The notices join the submitted prompt.
	require.NoError(t, orch.HandleTask(context.Background(), task))
	prompt := h.prov.sess.promptSnapshot()[0]
	require.Contains(t, prompt, "Multica runtime notices")
	require.Contains(t, prompt, "not allowlisted")
	require.Contains(t, prompt, "local (command) servers are disabled")
}

// The previous run's skills in the reused rotating directory are neutralized,
// so a different agent's skills never leak into this turn.
func TestMaterializeAgentConfig_NeutralizesStaleSkills(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecSubstrate())

	// Two run IDs that map to the same rotating side.
	first := materializeTask()
	second := materializeTask()
	first.RunID = "run-1"
	second.RunID = "run-2"
	for skillSideFor(second.RunID) != skillSideFor(first.RunID) {
		second.RunID += "x"
	}
	first.AgentSkills = []multicaclient.Skill{{ID: "s1", Name: "stale-skill", Content: "old body"}}

	_, err := orch.materializeAgentConfig(context.Background(), first, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	dir := skillsDirPrefix + skillSideFor(first.RunID)
	_, ok := h.prov.sess.writtenFile(dir + "/stale-skill/SKILL.md")
	require.True(t, ok)

	// The second run claims no skills: the stale one is neutralized in place.
	_, err = orch.materializeAgentConfig(context.Background(), second, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	neutralized, ok := h.prov.sess.writtenFile(dir + "/stale-skill/SKILL.md")
	require.True(t, ok, "the stale skill file is rewritten")
	require.Empty(t, neutralized, "an emptied SKILL.md is skipped by OpenCode's parser")
}

// Malformed agent MCP config entries are dropped with a notice.
func TestMaterializeAgentConfig_MalformedMCPIsDropped(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"broken":{}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], `"broken"`)

	mcp, _ := materializedConfig(t, h.prov.sess)
	require.Empty(t, mcp, "no server survived")
}

// An unwritable workspace fails the run before submission.
func TestMaterializeAgentConfig_WriteErrorFails(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	h.prov.sess.writeErr = provider.ErrSessionClosed

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.ErrorIs(t, err, provider.ErrSessionClosed)
}

// The operator's per-profile agent_config fragment merges into the per-run
// opencode.json, under the bridge-owned keys: a fresh workspace yields
// fragment keys + mcp + skills and nothing else.
func TestMaterializeAgentConfig_MergesAgentConfigIntoFreshWorkspace(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()

	p := mcpProfile()
	p.AgentConfig = []byte(`{"websearch":false,"permissions":[{"action":"webfetch","resource":"*","effect":"deny"}]}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)
	require.Empty(t, notices)

	data, ok := h.prov.sess.writtenFile("opencode.json")
	require.True(t, ok)
	var written map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &written))
	require.Len(t, written, 4) // websearch, permissions, mcp, skills
	require.JSONEq(t, `false`, string(written["websearch"]))
	require.JSONEq(t, `[{"action":"webfetch","resource":"*","effect":"deny"}]`, string(written["permissions"]))
	require.Contains(t, written, "mcp")
	require.NotEmpty(t, written["skills"])
}

// Agent-written keys survive; keys the fragment overrides are replaced
// wholesale (top-level replace, no deep merge).
func TestMaterializeAgentConfig_AgentConfigOverridesAgentKeys(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()

	// A previous run (or the agent itself) left richer keys behind.
	require.NoError(t, h.prov.sess.WriteFile(context.Background(), "opencode.json",
		[]byte(`{"theme":"dark","instructions":{"mode":"primary","a":1}}`)))

	p := mcpProfile()
	p.AgentConfig = []byte(`{"instructions":"replaced","model":{"small":"m"}}`)

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	data, ok := h.prov.sess.writtenFile("opencode.json")
	require.True(t, ok)
	var written map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &written))
	require.JSONEq(t, `"dark"`, string(written["theme"]), "agent-written keys are preserved")
	require.JSONEq(t, `"replaced"`, string(written["instructions"]), "top-level replace, no deep merge")
	require.JSONEq(t, `{"small":"m"}`, string(written["model"]))
}

// A fragment without agent_config behaves exactly as before: only the owned
// keys are written.
func TestMaterializeAgentConfig_NoAgentConfigIsUnchanged(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)

	data, ok := h.prov.sess.writtenFile("opencode.json")
	require.True(t, ok)
	var written map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &written))
	require.Len(t, written, 2)
	require.Contains(t, written, "mcp")
	require.Contains(t, written, "skills")
}

// A fragment that somehow fails to decode (defensive: config validation
// guarantees an object) is skipped with a warning, and the run continues.
func TestMaterializeAgentConfig_BrokenAgentConfigIsSkipped(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()

	p := mcpProfile()
	// An invalid fragment can never come from Load (validation rejects it),
	// but a broken merge must not wedge materialization.
	p.AgentConfig = []byte(`{"a":{"b":`)

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	data, ok := h.prov.sess.writtenFile("opencode.json")
	require.True(t, ok)
	var written map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &written))
	require.Len(t, written, 2)
}

func TestAgentMCPServers(t *testing.T) {
	p := testConfig().Profiles["default"]

	// Native OpenCode shape passes through validated; unsupported servers are
	// dropped with notices.
	servers, notices, err := agentMCPServers([]byte(`{"mcp":{"ok":{"type":"local","command":["a"]},"x":{"type":"remote","url":"http://insecure.example.com"}}}`), p)
	require.NoError(t, err)
	require.Empty(t, servers)
	require.Len(t, notices, 2)
	require.Contains(t, notices[0], "local (command) servers are disabled")
	require.Contains(t, notices[1], "must be https")

	// Claude-style shape translates: env renamed, command coerced; with no
	// allowlist the translated remote is dropped, the local too.
	servers, notices, err = agentMCPServers([]byte(`{"mcpServers":{"run":{"command":"npx","env":{"A":"b"}}}}`), p)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Empty(t, servers)

	// Enable/disable overrides are unsupported.
	_, notices, err = agentMCPServers([]byte(`{"mcpServers":{"only":{"enabled":false}}}`), p)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], "enable/disable overrides")

	// A local server is honored when the profile opts in.
	profile := p
	profile.MCPHosts = []string{"mcp.example.com"}
	profile.MCPLocal = true
	servers, notices, err = agentMCPServers([]byte(`{"mcpServers":{"run":{"command":"npx"},"search":{"url":"https://mcp.example.com/v1"}}}`), profile)
	require.NoError(t, err)
	require.Empty(t, notices)
	require.Len(t, servers, 2)
}

func TestSanitizeSkillNames(t *testing.T) {
	name, ok := sanitizeSkillName("Code Review")
	require.True(t, ok)
	require.Equal(t, "code-review", name)
	_, ok = sanitizeSkillName("../escape")
	require.False(t, ok)
	_, ok = sanitizeSkillName(".hidden")
	require.False(t, ok)
	_, ok = sanitizeSkillName("has space and/slash")
	require.False(t, ok)
	path, ok := sanitizeSkillFilePath("sub/dir/file.txt")
	require.True(t, ok)
	require.Equal(t, "sub/dir/file.txt", path)
	_, ok = sanitizeSkillFilePath("../escape")
	require.False(t, ok)
	_, ok = sanitizeSkillFilePath("/absolute")
	require.False(t, ok)
}

// Operator MCP servers are written into the actor config every run and win
// name collisions with agent-configured servers.
func TestMaterializeAgentConfig_OperatorMCPServers(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	// An agent-configured server with the same name loses to the operator.
	task.AgentMCPConfig = []byte(`{"mcpServers":{"tools":{"url":"https://mcp.example.com/agent"},"agentown":{"url":"https://mcp.example.com/agent2"}}}`)

	p := mcpProfile()
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/operator"}}

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	mcp, _ := materializedConfig(t, h.prov.sess)
	require.Len(t, mcp, 2)
	require.Contains(t, string(mcp["tools"]), "operator", "the operator entry wins the collision")
	require.Contains(t, string(mcp["agentown"]), "agent2")
	require.NotContains(t, string(mcp["tools"]), "agent")
}

// Entries on a credentialed host carry the placeholder header — the actor
// workspace never holds credential material. Agent-supplied header values on
// such a host are replaced by the placeholder too (the gateway discards the
// received value anyway).
func TestMaterializeAgentConfig_MCPAuthPlaceholder(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"agent":{"url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer sk-agent-secret","X-Keep":"yes"}}}}`)

	p := mcpProfile()
	p.MCPServers = map[string]config.MCPServer{"operator": {URL: "https://mcp.example.com/operator"}}
	p.MCPAuth = map[string]config.MCPCredential{"mcp.example.com": {}}

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	data, ok := h.prov.sess.writtenFile("opencode.json")
	require.True(t, ok)
	// The written bytes carry no credential material: the agent's own header
	// value was replaced with the gateway placeholder.
	require.NotContains(t, string(data), "sk-agent-secret")
	require.Contains(t, string(data), "placeholder-injected-at-egress")

	var written struct {
		MCP map[string]struct {
			Headers map[string]string `json:"headers"`
			URL     string            `json:"url"`
		} `json:"mcp"`
	}
	require.NoError(t, json.Unmarshal(data, &written))
	for _, name := range []string{"operator", "agent"} {
		require.Equal(t, "Bearer placeholder-injected-at-egress", written.MCP[name].Headers["Authorization"], name)
	}
	require.Equal(t, "yes", written.MCP["agent"].Headers["X-Keep"], "other headers survive")
}

// Hosts covered by mcp_share_model_host get no placeholder: OpenCode's
// provider config supplies the Authorization shape there.
func TestMaterializeAgentConfig_SharedModelHostNoPlaceholder(t *testing.T) {
	cfg := withMCPProfile()
	p := cfg.Profiles["default"]
	p.ModelProvider = "mcp.example.com"
	p.MCPShareModelHost = true
	cfg.Profiles["default"] = p

	h := newHarness(t, cfg)
	orch := h.orchestrator(newRecSubstrate())
	task := materializeTask()
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/mcp"}}

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	mcp, _ := materializedConfig(t, h.prov.sess)
	require.Contains(t, string(mcp["tools"]), "mcp.example.com")
	require.NotContains(t, string(mcp["tools"]), "placeholder-injected-at-egress")
}
