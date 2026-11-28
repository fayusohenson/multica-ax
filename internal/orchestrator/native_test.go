package orchestrator

import (
	"cmp"
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

func nativeConfig() config.Config {
	cfg := testConfig()
	cfg.Endpoints["openai"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIResponses, Models: []config.EndpointModel{{ID: "gpt-5", Label: "GPT-5"}, {ID: "gpt-5-mini"}}}
	cfg.Endpoints["anthropic"] = config.ModelEndpoint{Type: agentapi.EndpointAnthropic, Models: []config.EndpointModel{{ID: "claude-x"}}}
	cfg.Profiles["native"] = config.Profile{
		ModelEndpoints: []string{"anthropic", "openai"},
		Harnesses:      []string{agentapi.HarnessCodex, agentapi.HarnessClaudeCode},
		DefaultModels:  map[string]string{agentapi.HarnessCodex: "openai/gpt-5-mini"},
		NetworkProfile: config.NetworkProfileLocked,
	}
	return cfg
}

var nativeRuntimes = []multicaclient.RegisteredRuntime{
	{ID: "rt-test", Profile: "default", Harness: agentapi.HarnessOpenCode, Provider: "opencode"},
	{ID: "rt-codex", Profile: "native", Harness: agentapi.HarnessCodex, Provider: "codex"},
	{ID: "rt-claude", Profile: "native", Harness: agentapi.HarnessClaudeCode, Provider: "claude"},
}

// A claim runs with its runtime's profile; the binding supplies only the
// agent's credentials.
func TestResolveProfile_RuntimeProfile(t *testing.T) {
	cfg := nativeConfig()
	creds := []config.HostCredential{{Host: "api.example.com"}}
	cfg.Bindings = map[string]config.Binding{"agent-1": {Credentials: creds}}
	h := newHarness(t, cfg)
	h.mc.runtimes = nativeRuntimes
	orch := h.orchestrator(newRecAX())

	name, harness, _, live, err := orch.resolveProfile("rt-codex")
	require.NoError(t, err)
	require.Equal(t, "native", name)
	require.Equal(t, agentapi.HarnessCodex, harness)
	require.Equal(t, creds, live.Bindings["agent-1"].Credentials)

	name, harness, _, _, err = orch.resolveProfile("rt-test")
	require.NoError(t, err)
	require.Equal(t, "default", name)
	require.Equal(t, agentapi.HarnessOpenCode, harness)

	_, _, _, _, err = orch.resolveProfile("rt-unknown")
	require.ErrorContains(t, err, `runtime "rt-unknown" is not registered by this bridge`)

	// Runtimes are registered at startup, so a reload may not change them.
	cfg = nativeConfig()
	p := cfg.Profiles["native"]
	p.Harnesses = []string{agentapi.HarnessCodex}
	cfg.Profiles["native"] = p
	require.ErrorContains(t, orch.ReloadConfig(cfg), "profile native harnesses")
	delete(cfg.Profiles, "native")
	require.ErrorContains(t, orch.ReloadConfig(cfg), "profile native removed")
	_, harness, _, _, err = orch.resolveProfile("rt-claude")
	require.NoError(t, err)
	require.Equal(t, agentapi.HarnessClaudeCode, harness)
}

// A run applies the claim's thinking level when its harness accepts it and,
// on Codex, a well-formed service tier, under the runtime's profile; the task
// keeps its name.
func TestHandleTask_NativeRuntimeAppliesReasoning(t *testing.T) {
	for _, tc := range []struct {
		name, runtimeID, wantProfile, wantThinking, wantTier string
		thinking, tier                                       string
		notices, absent                                      []string
	}{
		{
			name: "codex", runtimeID: "rt-codex", wantProfile: "native", wantThinking: "high", wantTier: "priority",
			absent: []string{"service tier"},
		},
		{
			name: "claude drops the tier", runtimeID: "rt-claude", wantProfile: "native", wantThinking: "high",
			notices: []string{`service tier "priority" is not supported on this runtime`},
		},
		{
			name: "opencode drops the tier", runtimeID: "rt-test", wantProfile: "default", wantThinking: "high",
			notices: []string{`service tier "priority" is not supported on this runtime`},
		},
		{
			name: "codex drops an unknown level and a malformed tier", runtimeID: "rt-codex", wantProfile: "native",
			thinking: "max", tier: "fast lane",
			notices: []string{
				`thinking level "max" is not supported by this runtime's harness; the default is used`,
				`service tier "fast lane" is not a valid service tier; the default is used`,
			},
		},
		{
			name: "claude drops an unknown level", runtimeID: "rt-claude", wantProfile: "native", thinking: "minimal",
			notices: []string{`thinking level "minimal" is not supported by this runtime's harness; the default is used`},
		},
		{
			name: "opencode passes any variant", runtimeID: "rt-test", wantProfile: "default", thinking: "deep-1", wantThinking: "deep-1",
			absent: []string{"thinking level"},
		},
		{
			name: "opencode drops a malformed level", runtimeID: "rt-test", wantProfile: "default", thinking: "very high",
			notices: []string{`thinking level "very high" is not supported by this runtime's harness; the default is used`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nativeConfig())
			h.mc.runtimes = nativeRuntimes
			orch := h.orchestrator(newRecAX())
			task := issueTask()
			task.Repos = nil
			task.RuntimeID = tc.runtimeID
			task.ThinkingLevel = cmp.Or(tc.thinking, "high")
			task.ServiceTier = cmp.Or(tc.tier, "priority")

			require.NoError(t, orch.HandleTask(context.Background(), task))

			r, err := h.store.Run(context.Background(), task.TaskID)
			require.NoError(t, err)
			require.Equal(t, tc.wantProfile, r.Profile)
			require.Equal(t, taskNameOn(task, nativeRuntimeHarness(tc.runtimeID)), r.ActorName, "the task name depends on the harness only, not the runtime")
			cfg := h.prov.sess.lastConfig(t)
			require.Equal(t, tc.wantThinking, cfg.ThinkingLevel)
			require.Equal(t, tc.wantTier, cfg.ServiceTier)
			prompt := h.prov.sess.promptSnapshot()[0]
			for _, notice := range tc.notices {
				require.Contains(t, prompt, notice)
			}
			for _, absent := range tc.absent {
				require.NotContains(t, prompt, absent)
			}
		})
	}
}

// Each runtime's pending model list is answered with its own catalog.
func TestSendHeartbeat_ReportsPerRuntimeCatalogs(t *testing.T) {
	h := newHarness(t, nativeConfig())
	h.mc.runtimes = nativeRuntimes
	h.mc.heartbeatAck = multicaclient.HeartbeatAck{PendingModelList: &struct {
		ID string `json:"id"`
	}{ID: "req-1"}}
	orch := h.orchestrator(newRecAX())

	orch.sendHeartbeat(context.Background())

	require.Len(t, h.mc.modelReports, 3)
	catalogs := map[string][]multicaclient.ModelEntry{}
	for _, report := range h.mc.modelReports {
		require.Equal(t, "req-1", report.requestID)
		require.Empty(t, report.errMsg)
		catalogs[report.runtimeID] = report.models
	}

	openCodeThinking := &multicaclient.ThinkingCatalog{SupportedLevels: []multicaclient.ThinkingLevel{
		{Value: "low", Label: "Low"}, {Value: "medium", Label: "Medium"}, {Value: "high", Label: "High"},
	}}
	require.Equal(t, []multicaclient.ModelEntry{
		{ID: "ep-a/model-a", Label: "model-a", Provider: "ep-a", Default: true, Thinking: openCodeThinking},
		{ID: "ep-a/model-b", Label: "model-b", Provider: "ep-a", Thinking: openCodeThinking},
	}, catalogs["rt-test"])

	tiers := []multicaclient.ServiceTier{{ID: "priority", Name: "Fast"}, {ID: "default", Name: "Standard"}}
	codexThinking := &multicaclient.ThinkingCatalog{SupportedLevels: []multicaclient.ThinkingLevel{
		{Value: "minimal", Label: "Minimal"}, {Value: "low", Label: "Low"}, {Value: "medium", Label: "Medium"},
		{Value: "high", Label: "High"}, {Value: "xhigh", Label: "Extra high"},
	}}
	require.Equal(t, []multicaclient.ModelEntry{
		{ID: "openai/gpt-5", Label: "GPT-5", Provider: "openai", Thinking: codexThinking, ServiceTiers: tiers},
		{ID: "openai/gpt-5-mini", Label: "gpt-5-mini", Provider: "openai", Default: true, Thinking: codexThinking, ServiceTiers: tiers},
	}, catalogs["rt-codex"], "Codex sees only its compatible endpoint, with its default model")

	require.Equal(t, []multicaclient.ModelEntry{{
		ID: "anthropic/claude-x", Label: "claude-x", Provider: "anthropic", Default: true,
		Thinking: &multicaclient.ThinkingCatalog{SupportedLevels: []multicaclient.ThinkingLevel{
			{Value: "low", Label: "Low"}, {Value: "medium", Label: "Medium"}, {Value: "high", Label: "High"},
			{Value: "xhigh", Label: "Extra high"}, {Value: "max", Label: "Max"},
		}},
	}}, catalogs["rt-claude"])
}

// A 404 for one runtime degrades readiness but still answers the others.
func TestSendHeartbeat_OneRuntimeGone(t *testing.T) {
	h := newHarness(t, nativeConfig())
	h.mc.runtimes = nativeRuntimes
	h.mc.heartbeatAck = multicaclient.HeartbeatAck{PendingModelList: &struct {
		ID string `json:"id"`
	}{ID: "req-1"}}
	h.mc.heartbeatErrs = map[string]error{"rt-claude": &multicaclient.APIError{Status: 404}}
	orch := h.orchestrator(newRecAX())

	orch.sendHeartbeat(context.Background())

	require.Zero(t, orch.LastHeartbeat())
	require.Len(t, h.mc.modelReports, 2)
}

func nativeRuntimeHarness(id string) string {
	for _, rt := range nativeRuntimes {
		if rt.ID == id {
			return rt.Harness
		}
	}
	return ""
}

// The catalog skips cold endpoints, always lists the default, and with no
// model names the discovery failure.
func TestModelCatalog_Discovery(t *testing.T) {
	h := newHarness(t, nativeConfig())
	h.mc.runtimes = nativeRuntimes
	orch := h.orchestrator(newRecAX())
	orch.models = fakeCatalog{}

	models, errMsg := orch.modelCatalog("rt-codex")
	require.Empty(t, errMsg)
	require.Equal(t, []string{"openai/gpt-5-mini"}, entryIDs(models), "the default is listed while discovery is cold")
	require.True(t, models[0].Default)

	orch.models = fakeCatalog{"openai": {{ID: "gpt-6"}}}
	models, errMsg = orch.modelCatalog("rt-codex")
	require.Empty(t, errMsg)
	require.Equal(t, []string{"openai/gpt-5-mini", "openai/gpt-6"}, entryIDs(models))
	require.True(t, models[0].Default, "the configured default, which runs use, even when discovery does not list it")
	require.False(t, models[1].Default)

	// A config without a default (validation rejects it) shows the discovery state.
	cfg := nativeConfig()
	cfg.Endpoints["openai"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIResponses}
	p := cfg.Profiles["native"]
	p.DefaultModels = nil
	cfg.Profiles["native"] = p
	require.NoError(t, orch.ReloadConfig(cfg))
	orch.models = fakeCatalog{}
	_, errMsg = orch.modelCatalog("rt-codex")
	require.Contains(t, errMsg, "still being discovered")
	orch.models = errCatalog{errs: map[string]string{"openai": "status 401"}}
	_, errMsg = orch.modelCatalog("rt-codex")
	require.Equal(t, "model discovery failed: status 401; set models or default_model", errMsg)
}

func entryIDs(models []multicaclient.ModelEntry) []string {
	var out []string
	for _, m := range models {
		out = append(out, m.ID)
	}
	return out
}

// slowCatalog turns warm after its first Wait.
type slowCatalog struct {
	fakeCatalog
	warm   fakeCatalog
	waited *bool
	err    string
}

func (c slowCatalog) Models(endpoint string) ([]config.EndpointModel, bool) {
	if *c.waited {
		return c.warm.Models(endpoint)
	}
	return c.fakeCatalog.Models(endpoint)
}

func (c slowCatalog) Wait(_ context.Context, endpoint string) ([]config.EndpointModel, bool) {
	*c.waited = true
	return c.Models(endpoint)
}

func (c slowCatalog) Err(string) string { return c.err }

// The configured default is offered even when discovery does not list it.
func TestResolveRunModel_PinnedDefault(t *testing.T) {
	cfg := testConfig()
	cfg.Endpoints["ep-a"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://models.example.com/v1"}
	p := cfg.Profiles["default"]
	p.DefaultModel = "ep-a/pinned"
	cfg.Profiles["default"] = p
	orch := newHarness(t, cfg).orchestrator(newRecAX())
	orch.models = fakeCatalog{"ep-a": {{ID: "m1"}}}
	m, notice, err := orch.resolveRunModel(context.Background(), cfg, "default", agentapi.HarnessOpenCode, "ep-a/pinned")
	require.NoError(t, err)
	require.Empty(t, notice)
	require.Equal(t, "ep-a/pinned", m.String())
}

// A pre-endpoint bare model id maps to the first compatible endpoint listing it.
func TestResolveRunModel_BareID(t *testing.T) {
	cfg := testConfig()
	cfg.Endpoints["ep-b"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, BaseURL: "https://other.example.com/v1"}
	cfg.Endpoints["claude"] = config.ModelEndpoint{Type: agentapi.EndpointAnthropic, Models: []config.EndpointModel{{ID: "shared"}}}
	p := cfg.Profiles["default"]
	p.ModelEndpoints = []string{"ep-a", "claude", "ep-b"}
	cfg.Profiles["default"] = p
	orch := newHarness(t, cfg).orchestrator(newRecAX())

	waited := false
	orch.models = slowCatalog{
		fakeCatalog: fakeCatalog{"claude": {{ID: "shared"}}, "ep-a": {{ID: "model-a"}, {ID: "shared"}}},
		warm:        fakeCatalog{"claude": {{ID: "shared"}}, "ep-a": {{ID: "model-a"}, {ID: "shared"}}, "ep-b": {{ID: "vendor/model-z"}}},
		waited:      &waited,
	}
	for ref, want := range map[string]string{
		"model-a":        "ep-a/model-a",
		"shared":         "ep-a/shared",
		"vendor/model-z": "ep-b/vendor/model-z",
	} {
		m, notice, err := orch.resolveRunModel(context.Background(), cfg, "default", agentapi.HarnessOpenCode, ref)
		require.NoError(t, err)
		require.Empty(t, notice, ref)
		require.Equal(t, want, m.String(), ref)
	}
	m, _, err := orch.resolveRunModel(context.Background(), cfg, "default", agentapi.HarnessClaudeCode, "shared")
	require.NoError(t, err)
	require.Equal(t, "claude/shared", m.String(), "only endpoints the harness may use")

	m, notice, err := orch.resolveRunModel(context.Background(), cfg, "default", agentapi.HarnessOpenCode, "gone")
	require.NoError(t, err)
	require.Equal(t, "ep-a/model-a", m.String())
	require.Contains(t, notice, `model "gone" is not offered by this runtime`)
}

// With several compatible endpoints the label names the endpoint's API, so
// the same model on two endpoints is distinguishable.
func TestModelCatalog_LabelsEndpointWhenSeveral(t *testing.T) {
	cfg := nativeConfig()
	cfg.Endpoints["chat"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, Models: []config.EndpointModel{{ID: "gpt-5-mini"}}}
	cfg.Endpoints["chat2"] = config.ModelEndpoint{Type: agentapi.EndpointOpenAIChat, Models: []config.EndpointModel{{ID: "gpt-5-mini"}}}
	cfg.Profiles["multi"] = config.Profile{
		ModelEndpoints: []string{"openai", "chat", "chat2"},
		Harnesses:      []string{agentapi.HarnessOpenCode},
		DefaultModels:  map[string]string{agentapi.HarnessOpenCode: "openai/gpt-5-mini"},
		NetworkProfile: config.NetworkProfileLocked,
	}
	h := newHarness(t, cfg)
	h.mc.runtimes = append(slices.Clone(nativeRuntimes), multicaclient.RegisteredRuntime{ID: "rt-multi", Profile: "multi", Harness: agentapi.HarnessOpenCode, Provider: "opencode"})
	orch := h.orchestrator(newRecAX())

	models, errMsg := orch.modelCatalog("rt-multi")
	require.Empty(t, errMsg)
	var labels []string
	for _, m := range models {
		labels = append(labels, m.Label)
	}
	require.Contains(t, labels, "GPT-5 · OpenAI Responses API")
	require.Contains(t, labels, "gpt-5-mini · OpenAI Responses API")
	require.Contains(t, labels, "gpt-5-mini · chat")
	require.Contains(t, labels, "gpt-5-mini · chat2", "endpoints of one type are told apart by name")

	orch.models = fakeCatalog{}
	models, _ = orch.modelCatalog("rt-multi")
	require.Equal(t, "gpt-5-mini · OpenAI Responses API", models[0].Label, "the inserted default is labelled too")
}
