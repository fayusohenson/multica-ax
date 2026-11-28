package identity

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeDaemonID(t *testing.T) {
	// The daemon ID is the host's identity in Multica, so it must not drift.
	require.Equal(t, "multica-ax-c670ac5684dcec2702dad4b3f6a893c9", NativeDaemonID("ws-1", "Multica AX", "claude"))
	require.NotEqual(t, NativeDaemonID("ws-1", "Multica AX", "claude"), NativeDaemonID("ws-1", "Multica AX", "codex"))
}
