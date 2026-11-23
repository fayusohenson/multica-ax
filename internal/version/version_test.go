package version

import (
	"os"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMulticaCLIMatchesBaseImage(t *testing.T) {
	dockerfile, err := os.ReadFile("../../images/base/Dockerfile")
	require.NoError(t, err)
	m := regexp.MustCompile(`(?m)^ARG MULTICA_CLI_VERSION=(\S+)$`).FindSubmatch(dockerfile)
	require.NotNil(t, m, "images/base/Dockerfile has no MULTICA_CLI_VERSION ARG")
	require.Equal(t, string(m[1]), MulticaCLI, "bump MulticaCLI with the base image's MULTICA_CLI_VERSION")
}
