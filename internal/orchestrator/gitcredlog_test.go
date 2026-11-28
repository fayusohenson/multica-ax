package orchestrator

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
)

// A default-named git Secret that is missing passes through at Debug; one
// named by an explicit secretRef warns.
func TestDeriveGateway_UnusableGitCredentialLogLevel(t *testing.T) {
	for _, tc := range []struct {
		name       string
		secretName string
		want       string
	}{
		{name: "implicit", want: "level=DEBUG"},
		{name: "explicit", secretName: "gh-pat", want: "level=WARN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := egressConfig()
			p := cfg.Profiles["default"]
			p.GitAuth = map[string]config.HostAuth{"github.com": {SecretName: tc.secretName}}
			cfg.Profiles["default"] = p
			h := newHarness(t, cfg)
			orch := h.orchestrator(newRecAX())
			var buf bytes.Buffer
			orch.logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

			_, err := orch.deriveRules(context.Background(), orch.liveConfig(), "multica-issue-issue-1", "default", config.Binding{}, "agent-1")
			require.NoError(t, err)
			require.Contains(t, buf.String(), "no usable git credential")
			require.Contains(t, buf.String(), tc.want)
		})
	}
}
