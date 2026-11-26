package agentapi

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRunConfigValidate(t *testing.T) {
	require.NoError(t, RunConfig{}.Validate())
	require.NoError(t, RunConfig{ThinkingLevel: "xhigh", ServiceTier: "priority"}.Validate())
	for _, bad := range []string{"high --x", `a"b`, "a\nb", "a=b", strings.Repeat("a", 65)} {
		require.Error(t, RunConfig{ThinkingLevel: bad}.Validate(), bad)
		require.Error(t, RunConfig{ServiceTier: bad}.Validate(), bad)
	}
}
