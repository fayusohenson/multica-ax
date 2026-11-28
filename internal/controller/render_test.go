package controller

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

func TestDeriveAtespace(t *testing.T) {
	tests := []struct {
		name        string
		workspaceID string
		want        string
	}{
		{"valid label passes through", "ws-demo-1", "ws-demo-1"},
		{"lowercasing adds the hash suffix", "01JWORKSPACE", "01jworkspace-d6366686"},
		{"illegal characters become dashes", "ws/demo 1", "ws-demo-1-de6d2f67"},
		{"distinct IDs do not collapse", "ws.demo.1", "ws-demo-1-353f54df"},
		{"long IDs truncate and keep the suffix", strings.Repeat("w", 80), strings.Repeat("w", 54) + "-6a55d271"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := deriveAtespace(tc.workspaceID)
			require.Equal(t, tc.want, got)
			require.LessOrEqual(t, len(got), 63)
		})
	}
}

// testInputs renders a standalone bridge as admitted by class, with its
// recorded workspace ID.
func testInputs(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult, secretsDigest string) renderInputs {
	return renderInputs{
		Class:         class,
		Bridge:        br,
		Conn:          standaloneConnection(br.Spec.Standalone),
		Admission:     admission{Placement: placement(class, br), CredentialNamespace: credentialNamespace(class, br)},
		WorkspaceID:   br.Status.WorkspaceID,
		Adopted:       adopted,
		SecretsDigest: secretsDigest,
	}
}

func renderTest(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult) (*workerRender, error) {
	return renderWorker(testInputs(class, br, adopted, ""), imageDefaults{Bridge: "bridge:1"})
}

func TestRenderEnvShape(t *testing.T) {
	br := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Spec.MaxConcurrency = 5 })
	class := testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) {
		c.Spec.Tasks.RunDeadline = &metav1.Duration{Duration: 2 * time.Hour}
		c.Spec.CredentialNamespace = "multica-creds"
	})
	render, err := renderTest(class, br, testAdoption())
	require.NoError(t, err)

	env := envMap(t, render.Env)
	for _, name := range []string{
		"MULTICA_BRIDGE_NAME", "AX_TASK_MEMORY_MB",
		"AX_TASK_CPU_MILLIS", "AX_TASK_TTL", "JOURNAL_BACKEND",
	} {
		require.NotContains(t, env, name, "unset optional values leave the worker's defaults")
	}
	cfg := render.Config
	require.Equal(t, "/var/lib/multica-ax/journal/journal.db", cfg.Journal.Path, "the journal lives in a directory the worker creates")
	require.Equal(t, "ws-demo-1", cfg.AX.Atespace)
	require.Equal(t, "multica-creds", cfg.Credentials.Namespace)
	require.Equal(t, testNamespace, cfg.BridgeNamespace, "a shared credential namespace gets the bridge's namespace")
	require.Equal(t, 2*time.Hour, cfg.AX.RunDeadline)
	require.Equal(t, 5, cfg.Multica.MaxConcurrency)

	render, err = renderTest(testClass(), br, testAdoption())
	require.NoError(t, err)
	require.Empty(t, render.Config.BridgeNamespace)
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
		class := testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) {
			c.Spec.Tasks.Resources = &multicavaxv1alpha1.TaskResources{Limits: tc.limits}
		})
		render, err := renderTest(class, testBridge(), testAdoption())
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

func TestSQLiteJournalClaim(t *testing.T) {
	class, br := testClass(), testBridge()
	render, err := renderTest(class, br, testAdoption())
	require.NoError(t, err)
	require.Equal(t, workerpod.JournalPath, render.Config.Journal.Path)
	p := placement(class, br)
	pod := desiredDeployment(class, br, p, render).Spec.Template.Spec
	container := pod.Containers[0]
	require.Contains(t, container.VolumeMounts, corev1.VolumeMount{Name: "journal", MountPath: workerpod.JournalVolumeDir})
	require.Contains(t, pod.Volumes, corev1.Volume{Name: "journal", VolumeSource: corev1.VolumeSource{
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: journalClaimName(p.Name)},
	}})
	require.Equal(t, int64(workerpod.UID), *pod.SecurityContext.FSGroup, "fsGroup lets the worker create the journal directory")
	require.True(t, *container.SecurityContext.ReadOnlyRootFilesystem)
	require.Contains(t, container.VolumeMounts, corev1.VolumeMount{Name: "tmp", MountPath: "/tmp"}, "a read-only root needs a writable /tmp")

	pvc := desiredJournalClaim(class, br, p)
	require.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, pvc.Spec.AccessModes)
	require.Equal(t, resource.MustParse("5Gi"), pvc.Spec.Resources.Requests[corev1.ResourceStorage])
	require.Nil(t, pvc.Spec.StorageClassName, "unset uses the cluster default")

	size := resource.MustParse("20Gi")
	custom := testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) {
		c.Spec.Journal = &multicavaxv1alpha1.JournalSpec{Type: multicavaxv1alpha1.JournalSQLite,
			SQLite: &multicavaxv1alpha1.SQLiteJournal{Size: &size, StorageClassName: "fast"}}
	})
	pvc = desiredJournalClaim(custom, br, p)
	require.Equal(t, size, pvc.Spec.Resources.Requests[corev1.ResourceStorage])
	require.Equal(t, "fast", *pvc.Spec.StorageClassName)
}

func TestRenderedConfigRoundTripsThroughLoad(t *testing.T) {
	render, err := renderTest(testClass(), testBridge(), testAdoption())
	require.NoError(t, err)

	var top map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(render.ConfigJSON, &top))
	require.ElementsMatch(t, []string{"model_endpoints", "provider_profiles", "agent_bindings"}, slices.Collect(maps.Keys(top)))

	cfg := render.Config
	gw := cfg.Endpoints["gw"]
	require.Equal(t, agentapi.EndpointOpenAIChat, gw.Type)
	require.Equal(t, "https://gw.example.com/v1", gw.BaseURL)
	require.Equal(t, []config.EndpointModel{{ID: "claude-sonnet-4", Label: "Claude Sonnet 4"}}, gw.Models)
	main := cfg.Profiles["main"]
	require.Equal(t, []string{"gw"}, main.ModelEndpoints)
	require.Equal(t, "gw/claude-sonnet-4", main.DefaultModel)
	require.Equal(t, "main", main.DisplayName, "the worker defaults the display name")
	require.Equal(t, []string{"github.com", "api.github.com"}, main.GitHosts)
	require.Empty(t, main.GitAuth, "hosts without overrides render no git_auth")
	require.Equal(t, config.NetworkProfileDeveloper, main.NetworkProfile)
	require.Equal(t, []string{"registry.npmjs.org"}, main.AllowedHosts)
	require.Equal(t, []string{"evil.example.com"}, main.BlockedHosts)
	require.Equal(t, map[string]config.MCPServer{"refs": {URL: "https://mcp.internal.example"}}, main.MCPServers)
	require.Equal(t, map[string]config.HostAuth{
		"mcp.internal.example": {Header: "X-Api-Key", SecretName: "mcp-cred", SecretKey: "key"},
	}, main.MCPAuth)
	require.Equal(t, []string{agentapi.HarnessOpenCode}, slices.Collect(maps.Keys(main.AgentConfig)))
	require.JSONEq(t, `{"theme":"dark"}`, string(main.AgentConfig[agentapi.HarnessOpenCode]))
	require.Len(t, main.ExtraGatewayRules, 1)
	require.JSONEq(t, `{"https":{"hostnames":["db.internal.example"],"ports":{"numbers":[5432]}}}`, string(main.ExtraGatewayRules[0]))

	require.Equal(t, []config.HostCredential{{Host: "git.internal.example", Header: "X-Git-Token", Prefix: new("Token ")}}, cfg.Bindings["agent-1"].Credentials)

	require.Equal(t, "https://multica.example.com", cfg.Multica.ServerURL)
	require.Equal(t, "ax-server.ax-system:8080", cfg.AX.ServerEndpoint)
	require.Equal(t, testClass().Spec.Tasks.Image, cfg.AX.TaskImage)
}

// Git, MCP and agent credentials share one shape; secretRef overrides the
// deterministic Secret.
func TestUniformCredentials(t *testing.T) {
	adopted := testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.GitCredentials = []multicavaxv1alpha1.HostCredential{
			{Host: "github.com"},
			{Host: "git.corp.example", Header: "X-Git-Token", Prefix: new("Token "), SecretRef: &multicavaxv1alpha1.SecretKeySelector{Name: "git-pat"}},
		}
	})
	cr := testCredentialsCR("agent-1", func(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) {
		cr.Spec.Credentials[0].SecretRef = &multicavaxv1alpha1.SecretKeySelector{Name: "agent-key", Key: "k"}
	})
	adopted.Bindings["agent-1"] = configBindingFromCR(cr)
	render, err := renderTest(testClass(), testBridge(), adopted)
	require.NoError(t, err)
	cfg := render.Config

	main := cfg.Profiles["main"]
	require.Equal(t, []string{"github.com", "git.corp.example"}, main.GitHosts)
	require.Equal(t, map[string]config.HostAuth{"git.corp.example": {Header: "X-Git-Token", Prefix: new("Token "), SecretName: "git-pat"}}, main.GitAuth)
	require.Equal(t, []config.HostCredential{{Host: "git.internal.example", Header: "X-Git-Token", Prefix: new("Token "), SecretName: "agent-key", SecretKey: "k"}},
		cfg.Bindings["agent-1"].Credentials)

	none := testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaAXProfile) {
		p.Spec.GitCredentials = []multicavaxv1alpha1.HostCredential{}
	})
	render, err = renderTest(testClass(), testBridge(), none)
	require.NoError(t, err)
	require.Empty(t, render.Config.Profiles["main"].GitHosts, "an empty list means no git hosts")

	unset := testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.GitCredentials = nil })
	render, err = renderTest(testClass(), testBridge(), unset)
	require.NoError(t, err)
	require.Equal(t, []string{"github.com", "api.github.com"}, render.Config.Profiles["main"].GitHosts, "unset keeps the default")
}

func TestTemplateHash(t *testing.T) {
	render := func(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult, secretsDigest string) string {
		t.Helper()
		out, err := renderWorker(testInputs(class, br, adopted, secretsDigest), imageDefaults{})
		require.NoError(t, err)
		return desiredDeployment(class, br, placement(class, br), out).Spec.Template.Annotations[templateHashAnnotation]
	}
	base := render(testClass(), testBridge(), testAdoption(), "digest-1")
	require.NotEmpty(t, base)
	require.Equal(t, base, render(testClass(), testBridge(), testAdoption(), "digest-1"))

	changed := map[string]string{
		"env": render(testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) {
			c.Spec.Tasks.RunDeadline = &metav1.Duration{Duration: 4 * time.Hour}
		}), testBridge(), testAdoption(), "digest-1"),
		"config": render(testClass(), testBridge(), testAdoptionWithProfile(func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.DefaultModel = "gw/other" }), "digest-1"),
		"image": render(testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) { c.Spec.Bridge.Image = "bridge:2" }),
			testBridge(), testAdoption(), "digest-1"),
		"secret ref": render(testClass(), testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
			br.Spec.AgentServerPasswordSecretRef.Key = "other"
		}), testAdoption(), "digest-1"),
		"secret value": render(testClass(), testBridge(), testAdoption(), "digest-2"),
	}
	for input, hash := range changed {
		require.NotEqual(t, base, hash, "changing the %s must change the hash", input)
	}
}

func TestRenderWorkerRejectsInvalidConfig(t *testing.T) {
	reservedAgentConfig := testAdoption()
	p := reservedAgentConfig.Profiles["main"]
	p.AgentConfig = map[string]json.RawMessage{agentapi.HarnessOpenCode: json.RawMessage(`{"mcp":{"server":{"url":"https://x.example.com"}}}`)}
	reservedAgentConfig.Profiles["main"] = p

	tests := []struct {
		name    string
		class   *multicavaxv1alpha1.MulticaAXBridgeClass
		br      *multicavaxv1alpha1.MulticaAXBridge
		adopted *adoptResult
		want    string
	}{
		{
			name:    "missing task image",
			class:   testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) { c.Spec.Tasks.Image = "" }),
			adopted: testAdoption(),
			want:    "no AX task image",
		},
		{
			name: "agent credentials naming one host twice",
			adopted: func() *adoptResult {
				a := testAdoption()
				a.Bindings["agent-1"] = config.Binding{Credentials: []config.HostCredential{{Host: "mcp.internal.example"}, {Host: "mcp.internal.example"}}}
				return a
			}(),
			want: "declares credentials for host",
		},
		{
			name: "http server URL",
			br: testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) {
				br.Spec.Standalone.ServerURL = "http://multica.example.com"
			}),
			adopted: testAdoption(),
			want:    "must be https",
		},
		{
			name:    "unpinned task image",
			class:   testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) { c.Spec.Tasks.Image = "ghcr.io/x/actor:latest" }),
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
			if tc.br == nil {
				tc.br = testBridge()
			}
			_, err := renderTest(tc.class, tc.br, tc.adopted)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestRenderedHarnessesAndTaskImage(t *testing.T) {
	render := func(t *testing.T, adopted *adoptResult) (*workerRender, config.Config) {
		t.Helper()
		render, err := renderTest(testClass(), testBridge(), adopted)
		require.NoError(t, err)
		return render, render.Config
	}

	t.Run("default", func(t *testing.T) {
		out, cfg := render(t, testAdoption())
		require.Equal(t, []string{agentapi.HarnessOpenCode}, cfg.ProfileHarnesses("main"), "an openai-chat endpoint runs only OpenCode")
		require.Empty(t, cfg.Profiles["main"].TaskImage)
		require.Len(t, out.Runtimes, 1)
	})

	t.Run("claude-code only, with a custom image, debug and no web tools", func(t *testing.T) {
		image := "ghcr.io/example/claude-code-task@sha256:" + strings.Repeat("c", 64)
		out, cfg := render(t, testAdoptionWithProfile(onAnthropic, func(p *multicavaxv1alpha1.MulticaAXProfile) {
			p.Spec.Harnesses = []multicavaxv1alpha1.Harness{multicavaxv1alpha1.HarnessClaudeCode}
			p.Spec.TaskImage = image
			p.Spec.Debug = true
			p.Spec.WebTools = multicavaxv1alpha1.WebToolsOff
			p.Spec.AgentConfig = &multicavaxv1alpha1.AgentConfig{ClaudeCode: &apiextensionsv1.JSON{Raw: []byte(`{"theme":"dark"}`)}}
		}))
		require.Equal(t, []string{agentapi.HarnessClaudeCode}, cfg.ProfileHarnesses("main"))
		require.Equal(t, image, cfg.Profiles["main"].TaskImage)
		require.True(t, cfg.Profiles["main"].Debug)
		require.Equal(t, config.WebToolsOff, cfg.Profiles["main"].WebTools)
		require.JSONEq(t, `{"theme":"dark"}`, string(cfg.Profiles["main"].AgentConfig[agentapi.HarnessClaudeCode]))
		require.Len(t, out.Runtimes, 1)
		require.Equal(t, "claude", out.Runtimes[0].Provider)
	})

	t.Run("every compatible harness", func(t *testing.T) {
		out, _ := render(t, testAdoptionWithProfile(onAnthropic, func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.AgentConfig = nil }))
		var harnesses []string
		for _, n := range out.Runtimes {
			harnesses = append(harnesses, n.Harness)
			require.Equal(t, out.Runtimes[0].DaemonID, n.DaemonID, "a profile's runtimes share its daemon")
		}
		require.Equal(t, []string{agentapi.HarnessClaudeCode, agentapi.HarnessOpenCode}, harnesses)
	})
}

func TestRenderWorkerRejectsInvalidProfile(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*multicavaxv1alpha1.MulticaAXProfile)
		want   string
	}{
		{
			name: "unpinned profile task image",
			mutate: func(p *multicavaxv1alpha1.MulticaAXProfile) {
				p.Spec.TaskImage = "ghcr.io/example/claude-code-task:latest"
			},
			want: "task_image",
		},
		{
			name: "claude-code on an openai endpoint",
			mutate: func(p *multicavaxv1alpha1.MulticaAXProfile) {
				p.Spec.Harnesses = []multicavaxv1alpha1.Harness{multicavaxv1alpha1.HarnessClaudeCode}
			},
			want: "harness claude-code has no compatible model endpoint",
		},
		{
			name: "agent config of a harness the profile does not run",
			mutate: func(p *multicavaxv1alpha1.MulticaAXProfile) {
				p.Spec.AgentConfig = &multicavaxv1alpha1.AgentConfig{ClaudeCode: &apiextensionsv1.JSON{Raw: []byte(`{}`)}}
			},
			want: `agent_config key "claude-code" is not one of the profile's harnesses`,
		},
		{
			name: "agents outside opencode",
			mutate: func(p *multicavaxv1alpha1.MulticaAXProfile) {
				onAnthropic(p)
				p.Spec.AgentConfig = nil
				p.Spec.Harnesses = []multicavaxv1alpha1.Harness{multicavaxv1alpha1.HarnessClaudeCode}
				p.Spec.Agents = []string{"build"}
			},
			want: "agents is only supported by the opencode harness",
		},
		{
			name:   "unknown harness",
			mutate: func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.Harnesses = []multicavaxv1alpha1.Harness{"aider"} },
			want:   "must be one of claude-code, codex, opencode",
		},
		{
			name:   "default model on another endpoint",
			mutate: func(p *multicavaxv1alpha1.MulticaAXProfile) { p.Spec.DefaultModel = "anthropic/claude-opus-4" },
			want:   "is not one of the profile's model_endpoints",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := renderTest(testClass(), testBridge(), testAdoptionWithProfile(tc.mutate))
			require.ErrorContains(t, err, tc.want)
			// The same check marks the profile itself not Accepted.
			_, err = validateProfile(testProfileCR("main", tc.mutate), testEndpoints(), testNamespace)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestValidateProfileMissingEndpoint(t *testing.T) {
	_, err := validateProfile(testProfileCR("main"), nil, testNamespace)
	cerr, ok := errors.AsType[*conditionError](err)
	require.True(t, ok, err)
	require.Equal(t, multicavaxv1alpha1.ReasonEndpointUnavailable, cerr.Reason)
}

// TestWireEnums keeps the CRD enums, the defaultModels key rule and the worker
// IDs in step: a value missing from a wire map would render as "".
func TestWireEnums(t *testing.T) {
	spec := func(file string) apiextensionsv1.JSONSchemaProps {
		data, err := os.ReadFile("../../config/crd/bases/" + file)
		require.NoError(t, err)
		var crd apiextensionsv1.CustomResourceDefinition
		require.NoError(t, yaml.Unmarshal(data, &crd))
		return crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	}
	enum := func(s apiextensionsv1.JSONSchemaProps) []string {
		var out []string
		for _, v := range s.Enum {
			var str string
			require.NoError(t, json.Unmarshal(v.Raw, &str))
			out = append(out, str)
		}
		return out
	}
	keys := func(m map[string]string) []string { return slices.Collect(maps.Keys(m)) }

	profile := spec("multica-ax.dev_multicaaxprofiles.yaml")
	harnesses := enum(*profile.Properties["harnesses"].Items.Schema)
	harnessMap := stringKeyed(wireHarness)
	require.ElementsMatch(t, harnesses, keys(harnessMap))
	require.ElementsMatch(t, agentapi.Harnesses(), slices.Collect(maps.Values(harnessMap)))
	rules := profile.Properties["defaultModels"].XValidations
	require.Len(t, rules, 1)
	var ruleKeys []string
	for _, m := range regexp.MustCompile(`'([^']+)'`).FindAllStringSubmatch(rules[0].Rule, -1) {
		ruleKeys = append(ruleKeys, m[1])
	}
	require.ElementsMatch(t, harnesses, ruleKeys)

	endpointMap := stringKeyed(wireEndpointType)
	require.ElementsMatch(t, enum(spec("multica-ax.dev_multicaaxmodelendpoints.yaml").Properties["type"]), keys(endpointMap))
	require.ElementsMatch(t, agentapi.EndpointTypes(), slices.Collect(maps.Values(endpointMap)))

	networkMap := stringKeyed(wireNetworkProfile)
	require.ElementsMatch(t, enum(profile.Properties["networkProfile"]), keys(networkMap))
	require.ElementsMatch(t, []string{config.NetworkProfileDeveloper, config.NetworkProfileLocked}, slices.Collect(maps.Values(networkMap)))
	webMap := stringKeyed(wireWebTools)
	require.ElementsMatch(t, enum(profile.Properties["webTools"]), keys(webMap))
	require.ElementsMatch(t, []string{config.WebToolsBuiltin, config.WebToolsOff}, slices.Collect(maps.Values(webMap)))
}

func stringKeyed[K ~string](m map[K]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[string(k)] = v
	}
	return out
}
