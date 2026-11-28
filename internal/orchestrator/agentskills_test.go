package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/agentclient"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/egress"
	"github.com/fayusohenson/multica-ax/internal/gateway"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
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

func specFor(t *testing.T, p config.Profile, modelHosts map[string]bool) runSpec {
	return runSpec{
		profileName: "default", profile: p, harness: agentapi.HarnessOpenCode,
		model: runModel{ModelRef: config.ModelRef{Endpoint: "ep-a", Model: "model-a"}, ep: testConfig().Endpoints["ep-a"]},
		gw:    gatewayFor(t, p, modelHosts),
	}
}

// gatewayFor derives p's gateway with a model endpoint on each of
// modelHosts.
func gatewayFor(t *testing.T, p config.Profile, modelHosts map[string]bool) gateway.Derived {
	t.Helper()
	cfg := testConfig()
	cfg.Profiles["default"] = p
	in := cfg.GatewayInput("default")
	in.TaskToken = config.TaskTokenCredentialRef("creds", "task")
	for host := range modelHosts {
		in.EndpointCredentials[host] = egress.Credential{Header: "X-Api-Key", Prefix: "Key ", Secret: egress.SecretRef{Namespace: "creds", Secret: "endpoint", Key: "key"}}
	}
	gw, err := gateway.Derive(in)
	require.NoError(t, err)
	return gw
}

// A claim's skills are written to the session and its MCP servers configured.
func TestMaterializeAgentConfig_WritesSkillsAndMCP(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentSkills = []multicaclient.Skill{{
		ID: "s1", Source: "workspace", Name: "review", Content: "---\nname: review\n---\nBody",
		Files: []multicaclient.SkillFile{{Path: "scripts/run.sh", Content: "echo"}},
	}}
	task.AgentMCPConfig = []byte(`{"mcpServers":{"search":{"url":"https://mcp.example.com/v1"}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	require.Empty(t, notices)

	cfg := h.prov.sess.lastConfig(t)
	require.Equal(t, map[string]agentapi.MCPServer{
		"search": {Type: "remote", URL: "https://mcp.example.com/v1"},
	}, cfg.MCPServers)
	require.Empty(t, cfg.Settings)

	skill, ok := h.prov.sess.skillFile("review/SKILL.md")
	require.True(t, ok)
	require.Contains(t, string(skill), "name: review")
	_, ok = h.prov.sess.skillFile("review/scripts/run.sh")
	require.True(t, ok)
}

func TestMaterializeAgentConfig_VerifiesFileDigests(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	sum := sha256.Sum256([]byte("echo"))
	task.AgentSkills = []multicaclient.Skill{{
		ID: "s1", Source: "workspace", Name: "review", Content: "Body",
		Files: []multicaclient.SkillFile{
			{Path: "good.sh", Content: "echo", SHA256: "sha256:" + hex.EncodeToString(sum[:])},
			{Path: "bad.sh", Content: "echo", SHA256: "sha256:" + strings.Repeat("0", 64)},
		},
	}}

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	require.Equal(t, []string{`skill "review" file "bad.sh" skipped: digest mismatch`}, notices)
	_, ok := h.prov.sess.skillFile("review/good.sh")
	require.True(t, ok)
	_, ok = h.prov.sess.skillFile("review/bad.sh")
	require.False(t, ok)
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

	orch.prepareSkills(context.Background(), &task)
	require.Empty(t, task.AgentSkillRefs)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], `skill "missing" skipped`)

	_, ok := h.prov.sess.skillFile("resolved/SKILL.md")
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

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	require.Len(t, notices, 2)

	cfg := h.prov.sess.lastConfig(t)
	require.Equal(t, map[string]agentapi.MCPServer{
		"allowed": {Type: "remote", URL: "https://mcp.example.com/v1"},
	}, cfg.MCPServers)

	require.NoError(t, orch.HandleTask(context.Background(), task))
	prompt := h.prov.sess.promptSnapshot()[0]
	require.Contains(t, prompt, "Multica runtime notices")
	require.Contains(t, prompt, "not allowlisted")
	require.Contains(t, prompt, "local (command) servers are disabled")
}

// Each run replaces the previous run's skills, so a different agent's skills
// never leak into this turn.
func TestMaterializeAgentConfig_ReplacesPreviousSkills(t *testing.T) {
	h := newHarness(t, testConfig())
	orch := h.orchestrator(newRecAX())
	first, second := materializeTask(), materializeTask()
	first.AgentSkills = []multicaclient.Skill{{ID: "s1", Name: "stale-skill", Content: "old body"}}
	second.AgentSkills = []multicaclient.Skill{{ID: "s2", Name: "fresh-skill", Content: "new body"}}

	_, err := orch.materializeAgentConfig(context.Background(), first, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	_, err = orch.materializeAgentConfig(context.Background(), second, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	_, stale := h.prov.sess.skillFile("stale-skill/SKILL.md")
	require.False(t, stale)
	_, fresh := h.prov.sess.skillFile("fresh-skill/SKILL.md")
	require.True(t, fresh)
	require.Equal(t, 2, h.prov.sess.skillClears)
}

func TestMaterializeAgentConfig_MalformedMCPIsDropped(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"broken":{}}}`)

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], `"broken"`)

	cfg := h.prov.sess.lastConfig(t)
	require.Empty(t, cfg.MCPServers, "no server survived")
}

func TestMaterializeAgentConfig_WriteErrorFails(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentSkills = []multicaclient.Skill{{ID: "s1", Name: "review", Content: "body"}}
	h.prov.sess.writeErr = agentclient.ErrSessionClosed

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.ErrorIs(t, err, agentclient.ErrSessionClosed)
}

func TestMaterializeAgentConfig_ConfigureErrorFails(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	h.prov.sess.configureErr = agentclient.ErrSessionGone

	_, err := orch.materializeAgentConfig(context.Background(), materializeTask(), h.prov.sess, specFor(t, mcpProfile(), nil))
	require.ErrorIs(t, err, agentclient.ErrSessionGone)
}

// The profile's agent_config reaches the harness verbatim as Settings; the
// harness owns merging it into its native config.
func TestMaterializeAgentConfig_PassesAgentConfig(t *testing.T) {
	for _, agentConfig := range []string{"", `{"websearch":false,"permissions":[{"action":"webfetch","effect":"deny"}]}`} {
		h := newHarness(t, withMCPProfile())
		orch := h.orchestrator(newRecAX())
		p := mcpProfile()
		if agentConfig != "" {
			p.AgentConfig = map[string]json.RawMessage{agentapi.HarnessOpenCode: json.RawMessage(agentConfig), agentapi.HarnessCodex: json.RawMessage(`{}`)}
		}

		notices, err := orch.materializeAgentConfig(context.Background(), materializeTask(), h.prov.sess, specFor(t, p, nil))
		require.NoError(t, err)
		require.Empty(t, notices)
		cfg := h.prov.sess.lastConfig(t)
		require.Equal(t, agentConfig, string(cfg.Settings))
	}
}

func TestMaterializeAgentConfig_PassesWebTools(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	p := mcpProfile()
	p.WebTools = config.WebToolsOff

	_, err := orch.materializeAgentConfig(context.Background(), materializeTask(), h.prov.sess, specFor(t, p, nil))
	require.NoError(t, err)
	cfg := h.prov.sess.lastConfig(t)
	require.Equal(t, config.WebToolsOff, cfg.WebTools)
}

func TestAgentMCPServers(t *testing.T) {
	p := testConfig().Profiles["default"]

	// Native entries are validated as-is.
	servers, notices, err := agentMCPServers([]byte(`{"mcp":{"ok":{"type":"local","command":["a"]},"x":{"type":"remote","url":"http://insecure.example.com"}}}`), p, gatewayFor(t, p, nil).Owners)
	require.NoError(t, err)
	require.Empty(t, servers)
	require.Len(t, notices, 2)
	require.Contains(t, notices[0], "local (command) servers are disabled")
	require.Contains(t, notices[1], "must be https")

	// A translated Claude-style local server is still subject to MCPLocal.
	servers, notices, err = agentMCPServers([]byte(`{"mcpServers":{"run":{"command":"npx","env":{"A":"b"}}}}`), p, gatewayFor(t, p, nil).Owners)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Empty(t, servers)

	_, notices, err = agentMCPServers([]byte(`{"mcpServers":{"only":{"enabled":false}}}`), p, gatewayFor(t, p, nil).Owners)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	require.Contains(t, notices[0], "enable/disable overrides")

	profile := p
	profile.MCPHosts = []string{"mcp.example.com"}
	profile.MCPLocal = true
	servers, notices, err = agentMCPServers([]byte(`{"mcpServers":{"run":{"command":"npx"},"search":{"url":"https://mcp.example.com/v1"}}}`), profile, gatewayFor(t, profile, nil).Owners)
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
		"run":{"command":["npx","thing"],"env":{"TOKEN":"sk-local-secret"}}}}`), p, gatewayFor(t, p, nil).Owners)
	require.NoError(t, err)
	require.Equal(t, map[string]agentapi.MCPServer{
		"search": {Type: "remote", URL: "https://mcp.example.com/v1"},
		"run":    {Type: "local", Command: []string{"npx", "thing"}},
	}, servers)
	require.Equal(t, []string{
		`MCP server "run": its env was removed (local server env is not passed on this runtime); the command still runs`,
		`MCP server "search": its inline headers were removed (credentials never enter the sandbox); declare an MCP credential for host "mcp.example.com" on the runtime profile`,
	}, notices)

	// A credentialed host gets the placeholder in place of the inline value.
	p.MCPAuth = map[string]config.HostAuth{"mcp.example.com": {}}
	servers, notices, err = agentMCPServers([]byte(`{"mcp":{"search":{"type":"remote","url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer sk-agent-secret"}}}}`), p, gatewayFor(t, p, nil).Owners)
	require.NoError(t, err)
	require.Empty(t, notices)
	injectMCPPlaceholders(servers, gatewayFor(t, p, nil))
	require.Equal(t, map[string]string{"Authorization": "Bearer placeholder-injected-at-egress"}, servers["search"].Headers)
}

func TestSanitizeSkillNames(t *testing.T) {
	cases := []struct {
		name string
		fn   func(string) (string, bool)
		in   string
		want string
	}{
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

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, p, nil))
	require.NoError(t, err)

	cfg := h.prov.sess.lastConfig(t)
	require.Equal(t, map[string]agentapi.MCPServer{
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

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, p, nil))
	require.NoError(t, err)
	require.Empty(t, notices)

	cfg := h.prov.sess.lastConfig(t)
	for _, name := range []string{"operator", "agent"} {
		require.Equal(t, map[string]string{"Authorization": "Bearer placeholder-injected-at-egress"}, cfg.MCPServers[name].Headers, name)
	}
}

// Hosts covered by mcp_share_model_host send the endpoint's header with the
// placeholder: the gateway only replaces headers the request carries.
func TestMaterializeAgentConfig_SharedModelHostPlaceholder(t *testing.T) {
	cfg := withMCPProfile()
	p := cfg.Profiles["default"]
	p.MCPShareModelHost = true
	cfg.Profiles["default"] = p

	h := newHarness(t, cfg)
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/mcp"}}

	_, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, p, map[string]bool{"mcp.example.com": true}))
	require.NoError(t, err)

	run := h.prov.sess.lastConfig(t)
	require.Equal(t, agentapi.MCPServer{Type: "remote", URL: "https://mcp.example.com/mcp", Headers: map[string]string{"X-Api-Key": "Key placeholder-injected-at-egress"}}, run.MCPServers["tools"])
}

// An agent credential on an mcp_auth host replaces that host's rule, so MCP
// servers there send the agent credential's header.
func TestMaterializeAgentConfig_AgentCredentialOnMCPAuthHost(t *testing.T) {
	cfg := withMCPProfile()
	p := cfg.Profiles["default"]
	p.MCPAuth = map[string]config.HostAuth{"mcp.example.com": {}}
	p.MCPServers = map[string]config.MCPServer{"tools": {URL: "https://mcp.example.com/mcp"}}
	cfg.Profiles["default"] = p
	cfg.Bindings = map[string]config.Binding{"agent-1": {Credentials: []config.HostCredential{{Host: "mcp.example.com", Header: "X-Agent-Key"}}}}

	h := newHarness(t, cfg)
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentMCPConfig = []byte(`{"mcpServers":{"agent":{"url":"https://mcp.example.com/v1","headers":{"Authorization":"Bearer sk-agent-secret"}}}}`)
	spec, err := orch.taskSpecFor(context.Background(), orch.liveConfig(), "multica-issue-1", "default", agentapi.HarnessOpenCode, task.AgentID, nil)
	require.NoError(t, err)
	rs := specFor(t, p, nil)
	rs.gw = spec.gw

	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, rs)
	require.NoError(t, err)
	require.Empty(t, notices)
	run := h.prov.sess.lastConfig(t)
	for _, name := range []string{"tools", "agent"} {
		require.Equal(t, map[string]string{"X-Agent-Key": "placeholder-injected-at-egress"}, run.MCPServers[name].Headers, name)
	}
}

func TestSanitizeSkillName(t *testing.T) {
	require.Equal(t, "code-review", sanitizeSkillName("Code Review"))
	require.Equal(t, "escape", sanitizeSkillName("../escape"))
	require.Equal(t, "hidden", sanitizeSkillName(".hidden"))
	require.Equal(t, "has-space-and-slash", sanitizeSkillName("has space and/slash"))
	require.Equal(t, "skill", sanitizeSkillName("///"))
	long := sanitizeSkillName(strings.Repeat("ab ", 50))
	require.LessOrEqual(t, len(long), maxSkillSlugLen)
	require.False(t, strings.HasSuffix(long, "-"))
}

func TestResolveSkillSlugs(t *testing.T) {
	got := resolveSkillSlugs([]multicaclient.Skill{
		{Name: "A B"}, {Name: "a-b"}, {Name: "a_b"}, {Name: "Environment"}, {Name: "multica"},
	})
	require.Equal(t, []string{"a-b", "a-b-multica", "a-b-multica-2", "environment-multica", "multica-multica"}, got)
}

func TestImageSkillNamesMatchImage(t *testing.T) {
	entries, err := os.ReadDir("../../images/base/skills")
	require.NoError(t, err)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.ElementsMatch(t, imageSkillNames, names)
}

func TestMaterializeSkills_SuffixesCollisionsAndSkipsReservedFile(t *testing.T) {
	h := newHarness(t, withMCPProfile())
	orch := h.orchestrator(newRecAX())
	task := materializeTask()
	task.AgentSkills = []multicaclient.Skill{
		{ID: "s1", Name: "Environment", Content: "one", Files: []multicaclient.SkillFile{
			{Path: "./skill.md", Content: "overwrite"}, {Path: "SKILL.md", Content: "overwrite"}, {Path: "a.txt", Content: "a"},
		}},
		{ID: "s2", Name: "environment!", Content: "two"},
	}
	notices, err := orch.materializeAgentConfig(context.Background(), task, h.prov.sess, specFor(t, mcpProfile(), nil))
	require.NoError(t, err)
	require.Empty(t, notices)
	body, ok := h.prov.sess.skillFile("environment-multica/SKILL.md")
	require.True(t, ok)
	require.Contains(t, string(body), "name: environment-multica")
	require.Contains(t, string(body), "one")
	_, ok = h.prov.sess.skillFile("environment-multica/a.txt")
	require.True(t, ok)
	body, ok = h.prov.sess.skillFile("environment-multica-2/SKILL.md")
	require.True(t, ok)
	require.Contains(t, string(body), "two")
}
