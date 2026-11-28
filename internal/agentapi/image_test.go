package agentapi

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// The task images cannot import these constants, so pin the values they bake in.
func TestTaskImagesMatchContract(t *testing.T) {
	read := func(path string) string {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(b)
	}
	require.Contains(t, read("../../images/task/Dockerfile"), " "+ServerPath+"\n")
	entrypoint := read("../../images/base/entrypoint.sh")
	require.Contains(t, entrypoint, "${"+GitAuthEnv+":-}")
	require.Contains(t, entrypoint, "\nTRUST_BUNDLE="+EgressTrustBundle+"\n")
}
