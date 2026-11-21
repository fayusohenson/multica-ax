package orchestrator

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

func TestEnvNotes(t *testing.T) {
	t.Run("developer network, explicit or default", func(t *testing.T) {
		for _, p := range []config.Profile{{}, {NetworkProfile: config.NetworkProfileDeveloper}} {
			notes := envNotes(p, multicaclient.KindIssue)
			require.Contains(t, notes, "git, gh, the multica CLI")
			require.Contains(t, notes, "Package registries")
			require.Contains(t, notes, "never ask for a token")
		}
	})
	t.Run("locked profile must not promise registries", func(t *testing.T) {
		notes := envNotes(config.Profile{NetworkProfile: config.NetworkProfileLocked}, multicaclient.KindIssue)
		require.NotContains(t, notes, "Package registries")
		require.Contains(t, notes, "multica CLI")
	})
	t.Run("chat runs get no notes", func(t *testing.T) {
		require.Empty(t, envNotes(config.Profile{}, multicaclient.KindChat))
	})
	t.Run("squad runs get the notes", func(t *testing.T) {
		require.Contains(t, envNotes(config.Profile{}, multicaclient.KindSquad), "Sandbox notes")
	})
}
