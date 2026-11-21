package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/setup"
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
	cfg.Profiles = map[string]config.Profile{"default": {Model: "m"}}
	cfg.DefaultProfile = "default"
	return cfg
}

func TestRestartRequiredFields(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*config.Config)
		want   []string
	}{
		{"no change", func(*config.Config) {}, nil},
		// Profile changes, including harness and task_image, reach new tasks
		// through the spec fingerprint.
		{"reloadable only", func(c *config.Config) {
			c.Profiles = map[string]config.Profile{"other": {Model: "m2", Harness: "codex", TaskImage: "img@sha256:" + strings.Repeat("b", 64)}}
			c.Bindings = map[string]config.Binding{"agent": {Profile: "other"}}
			c.DefaultProfile = "other"
		}, nil},
		// Actors bake the password into their env at creation.
		{"password rotation", func(c *config.Config) { c.AgentServerPassword = "rotated" },
			[]string{"env:MULTICA_AGENT_SERVER_PASSWORD"}},
		{"non-reloadable", func(c *config.Config) {
			c.Multica.ServerURL = "https://other.example"
			c.Multica.Provider = "other_provider"
			c.Atenet.RouterEndpoint = "https://router2.example"
			c.Atenet.RouterCAFile = "/etc/router/ca.pem"
			c.Atenet.RouterClientCertFile = "/etc/router/tls.crt"
			c.Atenet.RouterClientKeyFile = "/etc/router/tls.key"
			c.Atenet.RouterServerName = "router.internal"
			c.AX.TaskImage = "img@sha256:" + strings.Repeat("a", 64)
			c.AX.TaskMemoryMB = 8192
			c.AX.TaskCPUMillis = 4000
			c.Journal.Backend = "postgres"
			c.Journal.PostgresURL = "postgres://db"
		}, []string{
			"atenet.router_ca_file",
			"atenet.router_client_cert_file",
			"atenet.router_client_key_file",
			"atenet.router_endpoint",
			"atenet.router_server_name",
			"ax.task_cpu_millis",
			"ax.task_image",
			"ax.task_memory_mb",
			"journal.backend",
			"journal.postgres_url",
			"multica.provider",
			"multica.server_url",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := baseConfig()
			tc.mutate(&next)
			require.Equal(t, tc.want, restartRequiredFields(baseConfig(), next))
		})
	}
}

func TestRunRequiresAgentServerPassword(t *testing.T) {
	for k, v := range map[string]string{
		"MULTICA_SERVER_URL":            "https://m.example",
		"MULTICA_TOKEN":                 "t",
		"MULTICA_WORKSPACE_ID":          "w",
		"ATENET_ROUTER_ENDPOINT":        "https://r",
		"CREDENTIAL_NAMESPACE":          "creds",
		"AX_SERVER_ENDPOINT":            "ax:8080",
		"AX_ATESPACE":                   "ate-ax",
		"AX_TASK_IMAGE":                 "img@sha256:" + strings.Repeat("a", 64),
		"MULTICA_AGENT_SERVER_PASSWORD": "",
	} {
		t.Setenv(k, v)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"provider_profiles":{"p":{"model":"m"}},"default_profile":"p"}`), 0o600))

	require.Equal(t, 1, run([]string{"--config", path}))
}

func TestDrainTimeout(t *testing.T) {
	require.Equal(t, 9*time.Minute+shutdownDrainGrace, drainTimeout(9*time.Minute))
	require.Equal(t, shutdownDrainCap, drainTimeout(2*time.Hour))
	require.Equal(t, shutdownDrainCap, drainTimeout(0))
	require.Equal(t, shutdownDrainCap, drainTimeout(-time.Hour))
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

func TestConnectEndpoint(t *testing.T) {
	got, err := connectEndpoint("https://router.example:8443/")
	require.NoError(t, err)
	require.Equal(t, "router.example:8443", got)

	got, err = connectEndpoint("https://router.example")
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(got, "router.example:"), got)

	_, err = connectEndpoint("router.example")
	require.Error(t, err)
}

func TestFormatReport(t *testing.T) {
	var buf bytes.Buffer
	formatReport(&buf, setup.Report{
		Secrets: []setup.SecretStatus{{
			Namespace: "creds", Name: "multica-default-model", Key: "api-key",
			Present: true, Placeholder: true, Action: "created",
		}},
		NamespacePolicy:  setup.NamespacePolicyStatus{Granted: true, Action: "granted-by-setup"},
		WorkspaceOK:      true,
		AXOK:             true,
		RuntimeID:        "rt-1",
		AgentUpdateLines: []string{"multica agent update agent-a --runtime-id rt-1"},
		Warnings:         []string{"restart the k8s-credential-provider Deployment"},
	})

	out := buf.String()
	for _, want := range []string{
		"secret creds/multica-default-model/api-key: created (placeholder)",
		"namespace policy: granted-by-setup",
		"ax: ok",
		"workspace: ok",
		"runtime_id: rt-1",
		"multica agent update agent-a --runtime-id rt-1",
		"warning: restart",
		"left in place",
	} {
		require.Contains(t, out, want)
	}
	require.NotContains(t, out, kube.PlaceholderSecretValue)
}

// The partial-writes note appears only when the run created secrets.
func TestFormatReportPartialWritesNote(t *testing.T) {
	for action, want := range map[string]bool{"created": true, "placeholder": true, "unchanged": false, "": false} {
		var buf bytes.Buffer
		report := setup.Report{}
		if action != "" {
			report.Secrets = []setup.SecretStatus{{Namespace: "n", Name: "s", Key: "k", Action: action}}
		}
		formatReport(&buf, report)
		require.Equal(t, want, strings.Contains(buf.String(), "left in place"), action)
	}
}
