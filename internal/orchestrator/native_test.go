package orchestrator

import (
	"cmp"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// nativeConfig adds Codex and Claude Code profiles to testConfig.
func nativeConfig() config.Config {
	cfg := testConfig()
	cfg.Profiles["codex"] = config.Profile{Harness: config.HarnessCodex, Model: "openai/gpt-5", ModelProvider: "openai", NetworkProfile: config.NetworkProfileLocked}
	cfg.Profiles["codex-mini"] = config.Profile{Harness: config.HarnessCodex, Model: "openai/gpt-5-mini", ModelProvider: "openai", NetworkProfile: config.NetworkProfileLocked}
	cfg.Profiles["claude"] = config.Profile{Harness: config.HarnessClaudeCode, Model: "anthropic/claude-x", ModelProvider: "anthropic", NetworkProfile: config.NetworkProfileLocked}
	return cfg
}

var nativeRuntimes = []multicaclient.RegisteredRuntime{
	{ID: "rt-test", Profile: "default", Provider: "opencode"},
	{ID: "rt-codex", Profile: "codex", Provider: "codex"},
	{ID: "rt-claude", Profile: "claude", Provider: "claude"},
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

	name, p, binding, _, err := orch.resolveProfile("agent-1", "rt-codex")
	require.NoError(t, err)
	require.Equal(t, "codex", name)
	require.Equal(t, config.HarnessCodex, p.Harness)
	require.Equal(t, creds, binding.Credentials)

	name, _, _, _, err = orch.resolveProfile("agent-1", "rt-test")
	require.NoError(t, err)
	require.Equal(t, "default", name)

	_, _, _, _, err = orch.resolveProfile("agent-1", "rt-unknown")
	require.ErrorContains(t, err, `runtime "rt-unknown" is not registered by this bridge`)

	cfg = nativeConfig()
	delete(cfg.Profiles, "claude")
	orch.ReloadConfig(cfg)
	_, _, _, _, err = orch.resolveProfile("agent-2", "rt-claude")
	require.ErrorContains(t, err, `serves profile "claude", which is not configured`)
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
			name: "codex", runtimeID: "rt-codex", wantProfile: "codex", wantThinking: "high", wantTier: "priority",
			absent: []string{"service tier"},
		},
		{
			name: "claude drops the tier", runtimeID: "rt-claude", wantProfile: "claude", wantThinking: "high",
			notices: []string{`service tier "priority" is not supported on this runtime`},
		},
		{
			name: "opencode drops the tier", runtimeID: "rt-test", wantProfile: "default", wantThinking: "high",
			notices: []string{`service tier "priority" is not supported on this runtime`},
		},
		{
			name: "codex drops an unknown level and a malformed tier", runtimeID: "rt-codex", wantProfile: "codex",
			thinking: "max", tier: "fast lane",
			notices: []string{
				`thinking level "max" is not supported by this runtime's harness; the default is used`,
				`service tier "fast lane" is not a valid service tier; the default is used`,
			},
		},
		{
			name: "claude drops an unknown level", runtimeID: "rt-claude", wantProfile: "claude", thinking: "minimal",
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

			r, err := h.store.Run(context.Background(), task.RunID)
			require.NoError(t, err)
			require.Equal(t, tc.wantProfile, r.Profile)
			require.Equal(t, taskName(task), r.ActorName, "the task name does not depend on the claim's runtime")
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
		require.True(t, report.supported)
		catalogs[report.runtimeID] = report.models
	}

	require.Equal(t, []multicaclient.ModelEntry{{
		ID: "model-a", Label: "model-a", Default: true,
		Thinking: &multicaclient.ThinkingCatalog{SupportedLevels: []multicaclient.ThinkingLevel{
			{Value: "low", Label: "Low"}, {Value: "medium", Label: "Medium"}, {Value: "high", Label: "High"},
		}},
	}}, catalogs["rt-test"])

	tiers := []multicaclient.ServiceTier{{ID: "priority", Name: "Fast"}, {ID: "default", Name: "Standard"}}
	codexThinking := &multicaclient.ThinkingCatalog{SupportedLevels: []multicaclient.ThinkingLevel{
		{Value: "minimal", Label: "Minimal"}, {Value: "low", Label: "Low"}, {Value: "medium", Label: "Medium"},
		{Value: "high", Label: "High"}, {Value: "xhigh", Label: "Extra high"},
	}}
	require.Equal(t, []multicaclient.ModelEntry{
		{ID: "openai/gpt-5", Label: "openai/gpt-5", Default: true, Thinking: codexThinking, ServiceTiers: tiers},
		{ID: "openai/gpt-5-mini", Label: "openai/gpt-5-mini", Thinking: codexThinking, ServiceTiers: tiers},
	}, catalogs["rt-codex"])

	require.Equal(t, []multicaclient.ModelEntry{{
		ID: "anthropic/claude-x", Label: "anthropic/claude-x", Default: true,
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

func TestModelCatalog_ProfileGone(t *testing.T) {
	h := newHarness(t, nativeConfig())
	h.mc.runtimes = nativeRuntimes
	orch := h.orchestrator(newRecAX())
	cfg := nativeConfig()
	delete(cfg.Profiles, "codex")
	orch.ReloadConfig(cfg)

	require.Nil(t, orch.modelCatalog("rt-codex"))
}
