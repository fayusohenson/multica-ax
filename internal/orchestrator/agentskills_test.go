package orchestrator

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/provider"
)

// materializeTask is a repo-less issue task, so HandleTask skips the clone.
func materializeTask() multicaclient.Task {
	task := issueTask()
	task.Repos = nil
	return task
}

// withMCPProfile allowlists mcp.example.com on the default profile.
func withMCPProfile() config.Config {
	cfg := testConfig()
	p := cfg.Profiles["default"]
	p.MCPHosts = []string{"mcp.example.com"}
	cfg.Profiles["default"] = p
	return cfg
}

func mcpProfile() config.Profile {
	return withMCPProfile().Profiles["default"]
}

// materializedConfig is the last applied RunConfig, with the per-run skill
// directory relative to the workspace (where the fake session's writes land).
func materializedConfig(t *testing.T, sess *fakeSession) (cfg provider.RunConfig, skillDir string) {
	t.Helper()
	cfg = sess.lastConfig(t)
	require.Len(t, cfg.SkillDirs, 2)
	require.Equal(t, bakedSkillsDir, cfg.SkillDirs[1])
	rel, ok := strings.CutPrefix(cfg.SkillDirs[0], workspaceDir+"/")
	require.True(t, ok, "the per-run skill dir %q must be absolute under the workspace", cfg.SkillDirs[0])
	require.True(t, strings.HasPrefix(rel, skillsDirPrefix), rel)
	return cfg, rel
}

// A claim's skills and MCP servers are materialized into the workspace and
// pointed at by the owned config keys.
func TestMaterializeAgentConfig_WritesSkillsAndMCP(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentSkills = []multicaclient.Skill{{
		ID: "s1", Source: "workspace", Name: "review", Content: "---\nname: review\n---\nBody",
		Files: []multicaclient.SkillFile{{Path: "scripts/run.sh", Content: "echo"}},
	}}
	task.AgentMCPConfig = []byte(`{"mcpServers":{"search":{"url":"https://mcp.example.com/v1"}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Empty(t, notices)

	cfg, skillDir := materializedConfig(t, h.prov.sess)
	require.Equal(t, map[string]provider.MCPServer{
		"search": {Type: "remote", URL: "https://mcp.example.com/v1"},
	}, cfg.MCPServers)
	require.Empty(t, cfg.Settings)

	skill, ok := h.prov.sess.writtenFile(skillDir + "/review/SKILL.md")
	require.True(t, ok)
	require.Contains(t, string(skill), "name: review")
	_, ok = h.prov.sess.writtenFile(skillDir + "/review/scripts/run.sh")
	require.True(t, ok)

	manifest, ok := h.prov.sess.writtenFile(skillDir + "/.multica-manifest.json")
	require.True(t, ok)
	require.Contains(t, string(manifest), "review")
}

// Hash-only skill refs are downloaded before materialization; a resolve
// failure is a notice, not a failed run.
func TestMaterializeAgentConfig_ResolvesSkillRefs(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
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

	_, skillDir := materializedConfig(t, h.prov.sess)
	_, ok := h.prov.sess.writtenFile(skillDir + "/resolved/SKILL.md")
	require.True(t, ok)
}

// MCP servers are filtered by the profile's allowlist; drops are surfaced as
// notices that reach the run prompt.
func TestMaterializeAgentConfig_FiltersMCPServers(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{
		"allowed":{"url":"https://mcp.example.com/v1"},
		"unknown":{"url":"https://elsewhere.example.com/v1"},
		"local":{"command":["npx","thing"]}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Len(t, notices, 2)

	cfg, _ := materializedConfig(t, h.prov.sess)
	require.Equal(t, map[string]provider.MCPServer{
		"allowed": {Type: "remote", URL: "https://mcp.example.com/v1"},
	}, cfg.MCPServers)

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
	orch := h.orchestrator(newRecAX())

	// Force both runs onto the same rotating side.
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

	_, err = orch.materializeAgentConfig(context.Background(), second, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	neutralized, ok := h.prov.sess.writtenFile(dir + "/stale-skill/SKILL.md")
	require.True(t, ok)
	require.Empty(t, neutralized, "OpenCode skips an empty SKILL.md")
}

func TestMaterializeAgentConfig_MalformedMCPIsDropped(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"broken":{}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], `"broken"`)

	cfg, _ := materializedConfig(t, h.prov.sess)
	require.Empty(t, cfg.MCPServers, "no server survived")
}

func TestMaterializeAgentConfig_WriteErrorFails(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	h.prov.sess.writeErr = provider.ErrSessionClosed

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, mcpProfile())
	require.ErrorIs(t, err, provider.ErrSessionClosed)
}

func TestMaterializeAgentConfig_ConfigureErrorFails(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	h.prov.sess.configureErr = provider.ErrSessionGone

	_, err := orch.materializeAgentConfig(context.Background(), materializeTask(), h.prov.sess, mcpProfile())
	require.ErrorIs(t, err, provider.ErrSessionGone)
}

// The profile's agent_config reaches the harness verbatim as Settings; the
// harness owns merging it into its native config.
func TestMaterializeAgentConfig_PassesAgentConfig(t *testing.T) {
	for _, agentConfig := range []string{"", `{"websearch":false,"permissions":[{"action":"webfetch","effect":"deny"}]}`} {
		h := newHarness(t, withMCPProfile())
		orch := h.orchestrator(newRecAX())
		p := mcpProfile()
		if agentConfig != "" {
			p.AgentConfig = json.RawMessage(agentConfig)
		}

		notices, err := orch.materializeAgentConfig(context.Background(), materializeTask(), h.prov.sess, p)
		require.NoError(t, err)
		require.Empty(t, notices)
		cfg, _ := materializedConfig(t, h.prov.sess)
		require.Equal(t, agentConfig, string(cfg.Settings))
	}
}

func TestMaterializeAgentConfig_PassesWebTools(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	p := mcpProfile()
	p.WebTools = config.WebToolsOff

	_, err := orch.materializeAgentConfig(context.Background(), materializeTask(), h.prov.sess, p)
	require.NoError(t, err)
	cfg, _ := materializedConfig(t, h.prov.sess)
	require.Equal(t, config.WebToolsOff, cfg.WebTools)
}

func TestAgentMCPServers(t *testing.T) {
	p := testConfig().Profiles["default"]

	// Native entries are validated as-is.
	servers, notices, err := agentMCPServers([]byte(`{"mcp":{"ok":{"type":"local","command":["a"]},"x":{"type":"remote","url":"http://insecure.example.com"}}}`), p)
	require.NoError(t, err)
	require.Empty(t, servers)
	require.Len(t, notices, 2)
	require.Contains(t, notices[0], "local (command) servers are disabled")
	require.Contains(t, notices[1], "must be https")

	// A translated Claude-style local server is still subject to MCPLocal.
	servers, notices, err = agentMCPServers([]byte(`{"mcpServers":{"run":{"command":"npx","env":{"A":"b"}}}}`), p)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Empty(t, servers)

	_, notices, err = agentMCPServers([]byte(`{"mcpServers":{"only":{"enabled":false}}}`), p)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], "enable/disable overrides")

	profile := p
	profile.MCPHosts = []string{"mcp.example.com"}
	profile.MCPLocal = true
	servers, notices, err = agentMCPServers([]byte(`{"mcpServers":{"run":{"command":"npx"},"search":{"url":"https://mcp.example.com/v1"}}}`), profile)
	require.NoError(t, err)
	require.Empty(t, notices)
	require.Len(t, servers, 2)
}

// Inline headers and env never reach the sandbox; the server is kept and the
// operator is told where to declare the credential instead.
func TestAgentMCPServers_StripsSecrets(t *testing.T) {
	p := mcpProfile()
	p.MCPLocal = true

	servers, notices, err := agentMCPServers([]byte(`{"mcpServers":{
		"search":{"url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer sk-agent-secret"}},
		"run":{"command":["npx","thing"],"env":{"TOKEN":"sk-local-secret"}}}}`), p)
	require.NoError(t, err)
	require.Equal(t, map[string]mcpServer{
		"search": {Type: "remote", URL: "https://mcp.example.com/v1"},
		"run":    {Type: "local", Command: []string{"npx", "thing"}},
	}, servers)
	require.Equal(t, []string{
		`MCP server "run": its env was removed (local server env is not passed on this runtime); the command still runs`,
		`MCP server "search": its inline headers were removed (credentials never enter the sandbox); declare an MCP credential for host "mcp.example.com" on the runtime profile`,
	}, notices)

	// A credentialed host gets the placeholder in place of the inline value.
	p.MCPAuth = map[string]config.HostAuth{"mcp.example.com": {}}
	servers, notices, err = agentMCPServers([]byte(`{"mcp":{"search":{"type":"remote","url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer sk-agent-secret"}}}}`), p)
	require.NoError(t, err)
	require.Empty(t, notices)
	injectMCPPlaceholders(servers, p)
	require.Equal(t, map[string]string{"Authorization": "Bearer placeholder-injected-at-egress"}, servers["search"].Headers)
}

func TestSanitizeSkillNames(t *testing.T) {
	cases := []struct {
		name string
		fn   func(string) (string, bool)
		in   string
		want string
	}{
		{"skill name", sanitizeSkillName, "Code Review", "code-review"},
		{"skill name escape", sanitizeSkillName, "../escape", ""},
		{"skill name hidden", sanitizeSkillName, ".hidden", ""},
		{"skill name slash", sanitizeSkillName, "has space and/slash", ""},
		{"file path", sanitizeSkillFilePath, "sub/dir/file.txt", "sub/dir/file.txt"},
		{"file path escape", sanitizeSkillFilePath, "../escape", ""},
		{"file path absolute", sanitizeSkillFilePath, "/absolute", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.fn(tc.in)
			require.Equal(t, tc.want != "", ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// Operator MCP servers are written every run and win name collisions with
// agent-configured ones.
func TestMaterializeAgentConfig_OperatorMCPServers(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"tools":{"url":"https://mcp.example.com/agent"},"agentown":{"url":"https://mcp.example.com/agent2"}}}`)

	p := mcpProfile()
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/operator"}}

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	cfg, _ := materializedConfig(t, h.prov.sess)
	require.Equal(t, map[string]provider.MCPServer{
		"tools":    {Type: "remote", URL: "https://mcp.example.com/operator"},
		"agentown": {Type: "remote", URL: "https://mcp.example.com/agent2"},
	}, cfg.MCPServers, "the operator entry wins the collision")
}

// Every entry on a credentialed host, agent-configured ones included, sends
// the placeholder header, so the workspace never holds credential material.
func TestMaterializeAgentConfig_MCPAuthPlaceholder(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"agent":{"url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer sk-agent-secret","X-Keep":"yes"}}}}`)

	p := mcpProfile()
	p.MCPServers = map[string]config.MCPServer{"operator": {URL: "https://mcp.example.com/operator"}}
	p.MCPAuth = map[string]config.HostAuth{"mcp.example.com": {}}

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)
	require.Empty(t, notices)

	cfg, _ := materializedConfig(t, h.prov.sess)
	for _, name := range []string{"operator", "agent"} {
		require.Equal(t, map[string]string{"Authorization": "Bearer placeholder-injected-at-egress"}, cfg.MCPServers[name].Headers, name)
	}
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
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/mcp"}}

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, p)
	require.NoError(t, err)

	run, _ := materializedConfig(t, h.prov.sess)
	require.Equal(t, provider.MCPServer{Type: "remote", URL: "https://mcp.example.com/mcp"}, run.MCPServers["tools"])
}
