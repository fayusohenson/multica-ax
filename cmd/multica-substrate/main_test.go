package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/setup"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

func baseConfig() config.Config {
	cfg := config.Config{}
	cfg.Multica.ServerURL = "https://multica.example"
	cfg.Multica.Token = "pat"
	cfg.Multica.WorkspaceID = "ws"
	cfg.Multica.BridgeName = "bridge"
	cfg.Multica.MaxConcurrency = 3
	cfg.Substrate.APIEndpoint = "substrate.example:443"
	cfg.Substrate.RouterEndpoint = "https://router.example"
	cfg.Substrate.Atespace = "ate"
	cfg.Substrate.CredentialNamespace = "creds"
	cfg.Substrate.ActorTTL = time.Hour
	cfg.Substrate.RunDeadline = time.Hour
	cfg.Substrate.SnapshotFidelity = "MEMORY"
	cfg.Journal.Backend = "sqlite"
	cfg.Journal.Path = "/tmp/journal.db"
	cfg.Profiles = map[string]config.Profile{"default": {ActorTemplate: "t", Model: "m"}}
	cfg.DefaultProfile = "default"
	return cfg
}

func TestRestartRequiredFields_NoChange(t *testing.T) {
	require.Empty(t, restartRequiredFields(baseConfig(), baseConfig()))
}

func TestRestartRequiredFields_PasswordRotation(t *testing.T) {
	next := baseConfig()
	next.OpenCodeServerPassword = "rotated"
	// Actors bake the password into their immutable template env, so a
	// rotated password must be reported as restart-required.
	require.Equal(t, []string{"env:OPENCODE_SERVER_PASSWORD"}, restartRequiredFields(baseConfig(), next))
}

func TestRestartRequiredFields_ReloadableOnly(t *testing.T) {
	next := baseConfig()
	next.Profiles = map[string]config.Profile{"other": {ActorTemplate: "t2", Model: "m2"}}
	next.Bindings = map[string]config.Binding{"agent": {Profile: "other"}}
	next.DefaultProfile = "default"
	require.Empty(t, restartRequiredFields(baseConfig(), next))
}

func TestRestartRequiredFields_NonReloadable(t *testing.T) {
	next := baseConfig()
	next.Multica.ServerURL = "https://other.example"
	next.Multica.Provider = "other_provider"
	next.Substrate.RouterEndpoint = "https://router2.example"
	next.Substrate.ActorImage = "img@sha256:" + strings.Repeat("a", 64)
	next.Substrate.ActorMemoryMB = 8192
	next.Substrate.ActorCPUMillis = 4000
	next.Journal.Backend = "postgres"
	next.Journal.PostgresURL = "postgres://db"

	require.Equal(t, []string{
		"journal.backend",
		"journal.postgres_url",
		"multica.provider",
		"multica.server_url",
		"substrate.actor_cpu_millis",
		"substrate.actor_image",
		"substrate.actor_memory_mb",
		"substrate.router_endpoint",
	}, restartRequiredFields(baseConfig(), next))
}

// A missing OPENCODE_SERVER_PASSWORD is a startup failure: unauthenticated actors.
func TestRunRequiresOpenCodeServerPassword(t *testing.T) {
	for k, v := range map[string]string{
		"MULTICA_SERVER_URL":             "https://m.example",
		"MULTICA_TOKEN":                  "t",
		"MULTICA_WORKSPACE_ID":           "w",
		"SUBSTRATE_API_ENDPOINT":         "a",
		"SUBSTRATE_ROUTER_ENDPOINT":      "https://r",
		"SUBSTRATE_ATESPACE":             "ate",
		"SUBSTRATE_CREDENTIAL_NAMESPACE": "creds",
	} {
		t.Setenv(k, v)
	}
	t.Setenv("OPENCODE_SERVER_PASSWORD", "")

	path := filepath.Join(t.TempDir(), "config.json")
	doc := `{"provider_profiles":{"p":{"actor_template":"a","model":"m"}},"default_profile":"p"}`
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))

	require.Equal(t, 1, run([]string{"--config", path}))
}

func TestDrainTimeout(t *testing.T) {
	// The run deadline bounds the drain, and the drain is itself hard-capped
	// so a wedged run cannot hold the pod past its grace period.
	require.Equal(t, 9*time.Minute+shutdownDrainGrace, drainTimeout(9*time.Minute))
	require.Equal(t, shutdownDrainCap, drainTimeout(2*time.Hour))
	require.Equal(t, shutdownDrainCap, drainTimeout(0))
	require.Equal(t, shutdownDrainCap, drainTimeout(-time.Hour))
}

// A stray positional after the flags would otherwise be silently ignored and
// the bridge daemon would start (register, claim real tasks) where the
// operator meant `setup` — rejected with the flag-parse exit code instead.
func TestRunRejectsPositionalArgs(t *testing.T) {
	// The intercept never fires for flags-then-"setup", so without the guard
	// this reaches the bridge wiring (which would exit 1 on the bad config).
	require.Equal(t, 2, run([]string{"--config", "x.json", "setup"}))
	require.Equal(t, 2, run([]string{"some-arg"}))
}

// The `setup` subcommand rejects its own stray positionals the same way.
func TestRunSetupCommandRejectsPositionalArgs(t *testing.T) {
	require.Equal(t, 2, run([]string{"setup", "stray"}))
}

func TestIsSetupInvocation(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{"bridge", nil, false},
		{"bridge config", []string{"--config", "c.json"}, false},
		{"version", []string{"version"}, false},
		{"check long", []string{"--check"}, true},
		{"check short", []string{"-check"}, true},
		{"check equals", []string{"--check=true"}, true},
		{"check after config", []string{"--config", "c.json", "--check"}, true},
		{"check equals true", []string{"--check=TRUE"}, true},
		{"check equals 1", []string{"--check=1"}, true},
		// Value-aware: a false value is bridge mode, so logs stay on stdout.
		{"check equals false", []string{"--check=false"}, false},
		{"check equals 0", []string{"--check=0"}, false},
		{"short equals false", []string{"-check=false"}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isSetupInvocation(tc.args))
		})
	}
}

func TestFormatReportFooterNotesPartialWrites(t *testing.T) {
	var buf bytes.Buffer
	formatReport(&buf, setup.Report{
		Templates: []setup.TemplateStatus{{Name: "tmpl-a", Profile: "default", Action: "created"}},
	})
	require.Contains(t, buf.String(), "left in place")

	buf.Reset()
	formatReport(&buf, setup.Report{
		Secrets: []setup.SecretStatus{{Namespace: "n", Name: "s", Key: "k", Action: "placeholder"}},
	})
	require.Contains(t, buf.String(), "left in place")

	// A report with nothing created needs no note.
	buf.Reset()
	formatReport(&buf, setup.Report{})
	require.NotContains(t, buf.String(), "left in place")
}

func TestFormatReport(t *testing.T) {
	var buf bytes.Buffer
	formatReport(&buf, setup.Report{
		Templates: []setup.TemplateStatus{{Name: "tmpl-a", Profile: "default", Action: "created"}},
		Secrets: []setup.SecretStatus{{
			Namespace: "creds", Name: "multica-default-model", Key: "api-key",
			Present: true, Placeholder: true, Action: "created",
		}},
		NamespacePolicy: setup.NamespacePolicyStatus{Granted: true, Action: "granted-by-setup"},
		WorkspaceOK:     true,
		AteapiOK:        true,
		RuntimeID:       "rt-1",
		AgentUpdateLines: []string{
			"multica agent update agent-a --runtime-id rt-1",
		},
		Warnings: []string{"restart the k8s-credential-provider Deployment"},
	})

	out := buf.String()
	require.Contains(t, out, "template tmpl-a (default): created")
	require.Contains(t, out, "secret creds/multica-default-model/api-key: created (placeholder)")
	require.Contains(t, out, "namespace policy: granted-by-setup")
	require.Contains(t, out, "ateapi: ok")
	require.Contains(t, out, "workspace: ok")
	require.Contains(t, out, "runtime_id: rt-1")
	require.Contains(t, out, "multica agent update agent-a --runtime-id rt-1")
	require.Contains(t, out, "warning: restart")
	require.NotContains(t, out, substrate.PlaceholderSecretValue, "secret values are never printed")
}
