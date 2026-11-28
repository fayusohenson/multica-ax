package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/journal"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
	"github.com/fayusohenson/multica-ax/internal/setup"
	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

func baseConfig() config.Config {
	var cfg config.Config
	cfg.Multica.ServerURL = "https://multica.example"
	cfg.Multica.Token = "pat"
	cfg.Multica.WorkspaceID = "ws"
	cfg.Multica.BridgeName = "bridge"
	cfg.Multica.MaxConcurrency = 3
	cfg.Atenet.RouterEndpoint = "https://router.example"
	cfg.AX.Atespace = "ate"
	cfg.Credentials.Namespace = "creds"
	cfg.AX.TaskTTL = time.Hour
	cfg.AX.RunDeadline = time.Hour
	cfg.Journal.Backend = "sqlite"
	cfg.Journal.Path = "/tmp/journal.db"
	cfg.Endpoints = map[string]config.ModelEndpoint{
		"claude": {Type: agentapi.EndpointAnthropic},
		"gpt":    {Type: agentapi.EndpointOpenAIResponses},
	}
	cfg.Profiles = map[string]config.Profile{"default": {ModelEndpoints: []string{"claude"}}}
	return cfg
}

// A refused reload keeps the running configuration, and every reload
// repeats the restart warning against the startup configuration.
func TestApplyReload(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	running := baseConfig()
	var got []config.Config
	var refuse error
	reload := func(cfg config.Config) error {
		if refuse != nil {
			return refuse
		}
		got = append(got, cfg)
		return nil
	}

	refuse = errors.New("restart required for: profile codex added")
	refused := baseConfig()
	refused.Multica.MaxConcurrency = 9
	for range 2 {
		require.False(t, applyReload(running, refused, reload, logger))
	}
	require.Empty(t, got)
	require.Equal(t, 2, strings.Count(logs.String(), "level=ERROR msg=\"configuration reload refused"), logs.String())
	require.Equal(t, 2, strings.Count(logs.String(), "restart required for change to multica.max_concurrency"))
	require.Contains(t, logs.String(), "profile codex added")

	refuse = nil
	applied := baseConfig()
	applied.Profiles = map[string]config.Profile{"default": {ModelEndpoints: []string{"claude"}, DefaultModel: "claude/m2"}}
	require.True(t, applyReload(running, applied, reload, logger))
	require.Equal(t, []config.Config{applied}, got)
}

// The pod's grace period covers the longest shutdown: the capped drain, the
// cancelled runs' wait, suspending idle tasks and deregistering.
func TestTerminationGraceCoversShutdown(t *testing.T) {
	require.Less(t, shutdownDrainCap+cancelDrainTimeout+suspendTimeout+deregisterTimeout, workerpod.TerminationGracePeriod)
}

// A timed-out drain reports the loops still pending, so shutdown can cancel
// the runs and wait for them again.
func TestDrainReportsPending(t *testing.T) {
	errCh := make(chan error, 2)
	errCh <- errors.New("boom")
	pending, failed := drain(errCh, 2, 10*time.Millisecond, slog.New(slog.DiscardHandler))
	require.Equal(t, 1, pending)
	require.True(t, failed)

	errCh <- context.Canceled
	pending, failed = drain(errCh, pending, time.Second, slog.New(slog.DiscardHandler))
	require.Zero(t, pending)
	require.False(t, failed)
}

// Stray positionals exit with the flag-parse code instead of starting the
// daemon (or provisioning) with the words ignored.
func TestRunRejectsPositionalArgs(t *testing.T) {
	for _, args := range [][]string{
		{"--config", "x.json", "setup"},
		{"some-arg"},
		{"setup", "stray"},
	} {
		require.Equal(t, 2, run(args), args)
	}
}

func TestFormatReport(t *testing.T) {
	var buf bytes.Buffer
	formatReport(&buf, setup.Report{
		Secrets: []setup.SecretStatus{{
			Namespace: "creds", Name: "multica-endpoint-openai", Key: "api-key",
			Placeholder: true, Action: setup.SecretCreated,
		}},
		NamespacePolicy:  setup.PolicyGrantedBySetup,
		WorkspaceOK:      true,
		AXOK:             true,
		Runtimes:         []multicaclient.RegisteredRuntime{{ID: "rt-2", Profile: "codex", Harness: "codex", Provider: "codex"}},
		AgentUpdateLines: []string{"bind agents in Multica to the runtime of their profile:", "  profile codex: multica agent update <agent-id> --runtime-id rt-2"},
		Warnings:         []string{"restart the k8s-credential-provider Deployment"},
	}, true)

	out := buf.String()
	for _, want := range []string{
		"secret creds/multica-endpoint-openai/api-key: created (placeholder)",
		"namespace policy: granted-by-setup",
		"ax: ok",
		"workspace: ok",
		"runtime_id: rt-2 (profile codex, codex, codex)",
		"  bind agents in Multica to the runtime of their profile:\n",
		"    profile codex: multica agent update <agent-id> --runtime-id rt-2\n",
		"warning: restart",
		"left in place",
	} {
		require.Contains(t, out, want)
	}
	require.NotContains(t, out, kube.PlaceholderSecretValue)
}

// The partial-writes note appears only when a failed run created secrets, not
// for a placeholder an earlier run left or a run that succeeded.
func TestFormatReportPartialWritesNote(t *testing.T) {
	for action, want := range map[setup.SecretAction]bool{setup.SecretCreated: true, setup.SecretPlaceholder: false, setup.SecretVerified: false, "": false} {
		report := setup.Report{}
		if action != "" {
			report.Secrets = []setup.SecretStatus{{Namespace: "n", Name: "s", Key: "k", Action: action}}
		}
		for _, failed := range []bool{true, false} {
			var buf bytes.Buffer
			formatReport(&buf, report, failed)
			require.Equal(t, want && failed, strings.Contains(buf.String(), "left in place"), action)
		}
	}
}

func TestShutdownBudgetFitsTerminationGracePeriod(t *testing.T) {
	// drainTimeout is capped, so any run deadline is bounded by the huge case.
	require.Less(t, shutdownBudget(24*time.Hour), workerpod.TerminationGracePeriod)
}

func TestJournalLockWaitOutlastsShutdownWithinStartupWindow(t *testing.T) {
	window := time.Duration(workerpod.StartupProbe.PeriodSeconds*workerpod.StartupProbe.FailureThreshold) * time.Second
	require.Less(t, shutdownBudget(24*time.Hour), journal.LockWait)
	require.Less(t, journal.LockWait, window)
}
