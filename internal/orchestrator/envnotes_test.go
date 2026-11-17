package orchestrator

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/multicaclient"
)

func TestBuildEnvNotes(t *testing.T) {
	t.Run("issue run with the developer default", func(t *testing.T) {
		notes := BuildEnvNotes(config.Profile{}, multicaclient.KindIssue)
		require.Contains(t, notes, "git, gh, the multica CLI")
		require.Contains(t, notes, "Package registries")
		require.Contains(t, notes, "never ask for a token")
	})
	t.Run("developer profile explicitly", func(t *testing.T) {
		require.Contains(t, BuildEnvNotes(config.Profile{NetworkProfile: config.NetworkProfileDeveloper}, multicaclient.KindIssue), "Package registries")
	})
	t.Run("locked profile must not promise registries", func(t *testing.T) {
		notes := BuildEnvNotes(config.Profile{NetworkProfile: config.NetworkProfileLocked}, multicaclient.KindIssue)
		require.NotContains(t, notes, "Package registries")
		require.Contains(t, notes, "multica CLI")
	})
	t.Run("chat runs get no notes", func(t *testing.T) {
		require.Empty(t, BuildEnvNotes(config.Profile{}, multicaclient.KindChat))
	})
	t.Run("squad runs get the notes", func(t *testing.T) {
		require.Contains(t, BuildEnvNotes(config.Profile{}, multicaclient.KindSquad), "Sandbox notes")
	})
}
