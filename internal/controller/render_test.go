package controller

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
)

func TestDeriveAtespace(t *testing.T) {
	tests := []struct {
		name        string
		workspaceID string
		want        string
	}{
		{"valid label passes through", "ws-demo-1", "ws-demo-1"},
		{"lowercasing adds the hash suffix", "01JWORKSPACE", "01jworkspace-" + hash8("01JWORKSPACE")},
		{"illegal characters become dashes", "ws/demo 1", "ws-demo-1-" + hash8("ws/demo 1")},
		{"distinct IDs do not collapse", "ws.demo.1", "ws-demo-1-" + hash8("ws.demo.1")},
		{"long IDs truncate and keep the suffix", strings.Repeat("w", 80), strings.Repeat("w", 63-9) + "-" + hash8(strings.Repeat("w", 80))},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := deriveAtespace(tc.workspaceID)
			require.Equal(t, tc.want, got)
			require.LessOrEqual(t, len(got), 63)
		})
	}
}

func renderTest(class *multicavaxv1alpha1.MulticaRuntimeClass, rt *multicavaxv1alpha1.MulticaRuntime, adopted *adoptResult) (*workerRender, error) {
	return renderWorker(class, rt, adopted, imageDefaults{Bridge: "bridge:1"}, "")
}

func TestRenderEnvShape(t *testing.T) {
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.MaxConcurrency = 5 })
	class := testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
		c.Spec.Tasks.RunDeadline = &metav1.Duration{Duration: 2 * time.Hour}
		c.Spec.CredentialNamespace = "multica-creds"
	})
	render, err := renderTest(class, rt, testAdoption())
	require.NoError(t, err)

	env := envMap(t, render.Env)
	for _, name := range []string{
		"MULTICA_SERVER_URL", "MULTICA_WORKSPACE_ID", "MULTICA_TOKEN", "MULTICA_AGENT_SERVER_PASSWORD",
		"AX_SERVER_ENDPOINT", "AX_ATESPACE", "AX_TASK_IMAGE", "ATENET_ROUTER_ENDPOINT",
		"CREDENTIAL_NAMESPACE", "AX_RUN_DEADLINE", "MAX_CONCURRENCY",
	} {
		require.Contains(t, env, name)
	}
	for _, name := range []string{
		"MULTICA_BRIDGE_NAME", "MULTICA_PROVIDER", "AX_TASK_MEMORY_MB",
		"AX_TASK_CPU_MILLIS", "AX_TASK_TTL", "JOURNAL_BACKEND",
	} {
		require.NotContains(t, env, name)
	}
	require.Equal(t, "/var/lib/multica-ax/journal/journal.db", env["JOURNAL_PATH"], "the journal lives in a directory the worker creates")
	require.Equal(t, "ws-demo-1", env["AX_ATESPACE"])
	require.Equal(t, "multica-creds", env["CREDENTIAL_NAMESPACE"])
	require.Equal(t, "2h0m0s", env["AX_RUN_DEADLINE"])
	require.Empty(t, env["MULTICA_TOKEN"])
}

func TestTaskLimits(t *testing.T) {
	tests := []struct {
		limits      corev1.ResourceList
		memory, cpu string
		err         string
	}{
		{limits: corev1.ResourceList{"memory": resource.MustParse("4Gi"), "cpu": resource.MustParse("1500m")}, memory: "4096", cpu: "1500"},
		{limits: corev1.ResourceList{"memory": resource.MustParse("1G")}, memory: "954"},
		{limits: corev1.ResourceList{"cpu": resource.MustParse("2")}, cpu: "2000"},
		{limits: corev1.ResourceList{"cpu": resource.MustParse("1000")}, err: "limits.cpu must be in"},
		{limits: corev1.ResourceList{"memory": resource.MustParse("0")}, err: "limits.memory must be positive"},
	}
	for _, tc := range tests {
		class := testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
			c.Spec.Tasks.Resources = &multicavaxv1alpha1.TaskResources{Limits: tc.limits}
		})
		render, err := renderTest(class, testRuntime(), testAdoption())
		if tc.err != "" {
			require.ErrorContains(t, err, tc.err)
			continue
		}
		require.NoError(t, err)
		env := envMap(t, render.Env)
		require.Equal(t, tc.memory, env["AX_TASK_MEMORY_MB"])
		require.Equal(t, tc.cpu, env["AX_TASK_CPU_MILLIS"])
	}
}

func TestSecretRefDefaultKeys(t *testing.T) {
	rt := testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
		rt.Spec.TokenSecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "creds"}
		rt.Spec.AgentServerPasswordSecretRef = multicavaxv1alpha1.SecretKeySelector{Name: "creds"}
	})
	class := testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
		c.Spec.Journal = &multicavaxv1alpha1.JournalSpec{
			Type:     multicavaxv1alpha1.JournalPostgres,
			Postgres: &multicavaxv1alpha1.PostgresJournal{URLSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "dsn"}},
		}
	})
	keys := map[string]string{}
	for _, s := range secretRefs(class, rt) {
		e := s.envVar()
		require.Empty(t, e.Value)
		keys[e.Name] = e.ValueFrom.SecretKeyRef.Name + "/" + e.ValueFrom.SecretKeyRef.Key
	}
	require.Equal(t, map[string]string{
		tokenEnvName:          "creds/token",
		serverPasswordEnvName: "creds/password",
		postgresURLEnvName:    "dsn/url",
	}, keys)
}

func TestSQLiteJournalMount(t *testing.T) {
	withPath := func(p string) *multicavaxv1alpha1.MulticaRuntimeClass {
		return testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
			c.Spec.Journal = &multicavaxv1alpha1.JournalSpec{Type: multicavaxv1alpha1.JournalSQLite, SQLite: &multicavaxv1alpha1.SQLiteJournal{Path: p}}
		})
	}
	class := withPath("/data/journal/journal.db")
	render, err := renderTest(class, testRuntime(), testAdoption())
	require.NoError(t, err)
	container := desiredDeployment(class, testRuntime(), render).Spec.Template.Spec.Containers[0]
	require.Contains(t, container.VolumeMounts, corev1.VolumeMount{Name: "journal", MountPath: "/data"})
	require.True(t, *container.SecurityContext.ReadOnlyRootFilesystem)
	require.Contains(t, container.VolumeMounts, corev1.VolumeMount{Name: "tmp", MountPath: "/tmp"}, "a read-only root needs a writable /tmp")

	for _, p := range []string{"/data/journal.db", "/data/./journal.db"} {
		_, err := renderTest(withPath(p), testRuntime(), testAdoption())
		require.ErrorContains(t, err, "needs at least three components", "%s would mount the volume at /", p)
	}
}

func TestWorkerResources(t *testing.T) {
	class := testClass()
	render, err := renderTest(class, testRuntime(), testAdoption())
	require.NoError(t, err)
	got := desiredDeployment(class, testRuntime(), render).Spec.Template.Spec.Containers[0].Resources
	require.Equal(t, "100m", got.Requests.Cpu().String())
	require.Equal(t, "512Mi", got.Limits.Memory().String())

	custom := &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}
	class.Spec.Bridge.Resources = custom
	require.Equal(t, *custom, desiredDeployment(class, testRuntime(), render).Spec.Template.Spec.Containers[0].Resources)
}

func loadRendered(t *testing.T, render *workerRender) config.Config {
	t.Helper()
	pairs := make([]string, 0, len(render.Env))
	for _, e := range render.Env {
		value := e.Value
		if e.ValueFrom != nil {
			value = "secret"
		}
		pairs = append(pairs, e.Name+"="+value)
	}
	cfg, err := config.Load(pairs, render.ConfigJSON)
	require.NoError(t, err)
	return cfg
}

func TestRenderedConfigRoundTripsThroughLoad(t *testing.T) {
	render, err := renderTest(testClass(), testRuntime(), testAdoption())
	require.NoError(t, err)

	var top map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(render.ConfigJSON, &top))
	require.ElementsMatch(t, []string{"provider_profiles", "agent_bindings", "default_profile"}, slices.Collect(maps.Keys(top)))

	cfg := loadRendered(t, render)
	main := cfg.Profiles["main"]
	require.Equal(t, "anthropic/claude-sonnet-4", main.Model)
	require.Equal(t, "gw.internal", main.ModelProvider)
	require.Equal(t, []string{"github.com", "api.github.com"}, main.GitHosts)
	require.Empty(t, main.GitAuth, "hosts without overrides render no git_auth")
	require.Equal(t, config.NetworkProfileDeveloper, main.NetworkProfile)
	require.Equal(t, []string{"registry.npmjs.org"}, main.AllowedHosts)
	require.Equal(t, []string{"evil.example.com"}, main.BlockedHosts)
	require.Equal(t, map[string]config.MCPServer{"refs": {URL: "https://mcp.internal.example"}}, main.MCPServers)
	require.Equal(t, map[string]config.HostAuth{
		"mcp.internal.example": {Header: "X-Api-Key", SecretName: "mcp-cred", SecretKey: "key"},
	}, main.MCPAuth)
	require.JSONEq(t, `{"theme":"dark"}`, string(main.AgentConfig))
	require.Len(t, main.ExtraGatewayRules, 1)
	require.JSONEq(t, `{"https":{"hostnames":["db.internal.example"],"ports":{"numbers":[5432]}}}`, string(main.ExtraGatewayRules[0]))

	agent := cfg.Bindings["agent-1"]
	require.Equal(t, "main", agent.Profile)
	require.Equal(t, []config.HostCredential{{Host: "git.internal.example", Header: "X-Git-Token", Prefix: "Token "}}, agent.Credentials)

	require.Equal(t, "main", cfg.DefaultProfile)
	require.Equal(t, "https://multica.example.com", cfg.Multica.ServerURL)
	require.Equal(t, "ax-server.ax-system:8080", cfg.AX.ServerEndpoint)
	require.Equal(t, testClass().Spec.Tasks.Image, cfg.AX.TaskImage)
}

// Git, MCP and agent credentials share one shape; secretRef overrides the
// deterministic Secret.
func TestUniformCredentials(t *testing.T) {
	adopted := testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaProfile) {
		p.Spec.GitCredentials = []multicavaxv1alpha1.HostCredential{
			{Host: "github.com"},
			{Host: "git.corp.example", Header: "X-Git-Token", Prefix: "Token ", SecretRef: &multicavaxv1alpha1.SecretKeySelector{Name: "git-pat"}},
		}
	})
	b := testBindingCR("agent-1", "main", func(b *multicavaxv1alpha1.MulticaAgentBinding) {
		b.Spec.Credentials[0].SecretRef = &multicavaxv1alpha1.SecretKeySelector{Name: "agent-key", Key: "k"}
	})
	adopted.Bindings["agent-1"] = configBindingFromCR(b)
	render, err := renderTest(testClass(), testRuntime(), adopted)
	require.NoError(t, err)
	cfg := loadRendered(t, render)

	main := cfg.Profiles["main"]
	require.Equal(t, []string{"github.com", "git.corp.example"}, main.GitHosts)
	require.Equal(t, map[string]config.HostAuth{"git.corp.example": {Header: "X-Git-Token", Prefix: "Token ", SecretName: "git-pat"}}, main.GitAuth)
	require.Equal(t, []config.HostCredential{{Host: "git.internal.example", Header: "X-Git-Token", Prefix: "Token ", SecretName: "agent-key", SecretKey: "k"}},
		cfg.Bindings["agent-1"].Credentials)

	none := testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaProfile) {
		p.Spec.GitCredentials = []multicavaxv1alpha1.HostCredential{}
	})
	render, err = renderTest(testClass(), testRuntime(), none)
	require.NoError(t, err)
	require.Empty(t, loadRendered(t, render).Profiles["main"].GitHosts, "an empty list means no git hosts")

	unset := testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaProfile) { p.Spec.GitCredentials = nil })
	render, err = renderTest(testClass(), testRuntime(), unset)
	require.NoError(t, err)
	require.Equal(t, []string{"github.com", "api.github.com"}, loadRendered(t, render).Profiles["main"].GitHosts, "unset keeps the default")
}

func TestConfigHash(t *testing.T) {
	render := func(class *multicavaxv1alpha1.MulticaRuntimeClass, rt *multicavaxv1alpha1.MulticaRuntime, adopted *adoptResult, secretsDigest string) *workerRender {
		t.Helper()
		out, err := renderWorker(class, rt, adopted, imageDefaults{}, secretsDigest)
		require.NoError(t, err)
		return out
	}
	base := render(testClass(), testRuntime(), testAdoption(), "digest-1").Hash
	require.Equal(t, base, render(testClass(), testRuntime(), testAdoption(), "digest-1").Hash)

	changed := map[string]string{
		"env": render(testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) {
			c.Spec.Tasks.RunDeadline = &metav1.Duration{Duration: 4 * time.Hour}
		}), testRuntime(), testAdoption(), "digest-1").Hash,
		"config": render(testClass(), testRuntime(), testAdoptionWithModel("other/model"), "digest-1").Hash,
		"image": render(testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) { c.Spec.Bridge.Image = "bridge:2" }),
			testRuntime(), testAdoption(), "digest-1").Hash,
		"secret ref": render(testClass(), testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) {
			rt.Spec.AgentServerPasswordSecretRef.Key = "other"
		}), testAdoption(), "digest-1").Hash,
		"secret value": render(testClass(), testRuntime(), testAdoption(), "digest-2").Hash,
	}
	for input, hash := range changed {
		require.NotEqual(t, base, hash, "changing the %s must change the hash", input)
	}
}

func TestRenderWorkerRejectsInvalidConfig(t *testing.T) {
	reservedAgentConfig := testAdoption()
	p := reservedAgentConfig.Profiles["main"]
	p.AgentConfig = json.RawMessage(`{"mcp":{"server":{"url":"https://x.example.com"}}}`)
	reservedAgentConfig.Profiles["main"] = p

	tests := []struct {
		name    string
		class   *multicavaxv1alpha1.MulticaRuntimeClass
		rt      *multicavaxv1alpha1.MulticaRuntime
		adopted *adoptResult
		want    string
	}{
		{
			name:    "missing task image",
			class:   testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) { c.Spec.Tasks.Image = "" }),
			adopted: testAdoption(),
			want:    "no AX task image",
		},
		{
			name:    "binding to an unknown profile",
			adopted: testAdoptionWithBinding("ghost"),
			want:    "bound to unknown profile",
		},
		{
			name:    "http server URL",
			rt:      testRuntime(func(rt *multicavaxv1alpha1.MulticaRuntime) { rt.Spec.ServerURL = "http://multica.example.com" }),
			adopted: testAdoption(),
			want:    "must be https",
		},
		{
			name:    "unpinned task image",
			class:   testClass(func(c *multicavaxv1alpha1.MulticaRuntimeClass) { c.Spec.Tasks.Image = "ghcr.io/x/actor:latest" }),
			adopted: testAdoption(),
			want:    "must be pinned by a sha256 digest",
		},
		{
			name:    "reserved agent_config key",
			adopted: reservedAgentConfig,
			want:    "reserved key",
		},
		{
			name: "git credential override for a host that is not a git host",
			adopted: func() *adoptResult {
				a := testAdoption()
				p := a.Profiles["main"]
				p.GitAuth = map[string]config.HostAuth{"elsewhere.example": {SecretName: "x"}}
				a.Profiles["main"] = p
				return a
			}(),
			want: "git_auth host",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.class == nil {
				tc.class = testClass()
			}
			if tc.rt == nil {
				tc.rt = testRuntime()
			}
			_, err := renderTest(tc.class, tc.rt, tc.adopted)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestRenderedHarnessAndTaskImage(t *testing.T) {
	load := func(t *testing.T, adopted *adoptResult) config.Profile {
		t.Helper()
		render, err := renderTest(testClass(), testRuntime(), adopted)
		require.NoError(t, err)
		return loadRendered(t, render).Profiles["main"]
	}

	t.Run("default", func(t *testing.T) {
		p := load(t, testAdoption())
		require.Equal(t, config.HarnessOpenCode, p.Harness)
		require.Empty(t, p.TaskImage)
	})

	t.Run("claude-code with its own image", func(t *testing.T) {
		image := "ghcr.io/fayusohenson/multica-ax-actor-claude-code@sha256:" + strings.Repeat("c", 64)
		p := load(t, testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaProfile) {
			p.Spec.Harness = multicavaxv1alpha1.HarnessClaudeCode
			p.Spec.TaskImage = image
		}))
		require.Equal(t, config.HarnessClaudeCode, p.Harness)
		require.Equal(t, image, p.TaskImage)
		require.JSONEq(t, `{"theme":"dark"}`, string(p.AgentConfig))
	})
}

func TestRenderWorkerRejectsInvalidHarness(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*multicavaxv1alpha1.MulticaProfile)
		want   string
	}{
		{
			name: "unpinned profile task image",
			mutate: func(p *multicavaxv1alpha1.MulticaProfile) {
				p.Spec.TaskImage = "ghcr.io/fayusohenson/multica-ax-actor-claude-code:latest"
			},
			want: "task_image",
		},
		{
			name: "claude-code on an openai provider",
			mutate: func(p *multicavaxv1alpha1.MulticaProfile) {
				p.Spec.Harness = multicavaxv1alpha1.HarnessClaudeCode
				p.Spec.ModelProvider = "openai"
			},
			want: "harness claude-code needs",
		},
		{
			name: "codex with agent config",
			mutate: func(p *multicavaxv1alpha1.MulticaProfile) {
				p.Spec.Harness = multicavaxv1alpha1.HarnessCodex
			},
			want: "does not support agent_config",
		},
		{
			name: "agents outside opencode",
			mutate: func(p *multicavaxv1alpha1.MulticaProfile) {
				p.Spec.Harness = multicavaxv1alpha1.HarnessClaudeCode
				p.Spec.Agents = []string{"build"}
			},
			want: "agents is only supported by the opencode harness",
		},
		{
			name: "unknown harness",
			mutate: func(p *multicavaxv1alpha1.MulticaProfile) {
				p.Spec.Harness = "aider"
			},
			want: "must be opencode, claude-code or codex",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := renderTest(testClass(), testRuntime(), testAdoptionWithProfile(tc.mutate))
			require.ErrorContains(t, err, tc.want)
			// The same check marks the profile itself not Ready.
			require.ErrorContains(t, validateProfile(testProfileCR("main", tc.mutate)), tc.want)
		})
	}
}

func TestProfileDebug(t *testing.T) {
	require.False(t, configProfileFromCR(testProfileCR("main")).Debug)
	debug := configProfileFromCR(testProfileCR("main", func(p *multicavaxv1alpha1.MulticaProfile) { p.Spec.Debug = true }))
	require.True(t, debug.Debug)
}

func TestProfileWebTools(t *testing.T) {
	require.Empty(t, configProfileFromCR(testProfileCR("main")).WebTools, "unset keeps the worker's default")
	off := configProfileFromCR(testProfileCR("main", func(p *multicavaxv1alpha1.MulticaProfile) { p.Spec.WebTools = multicavaxv1alpha1.WebToolsOff }))
	require.Equal(t, config.WebToolsOff, off.WebTools)
}
