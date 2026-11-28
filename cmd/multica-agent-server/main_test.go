package main

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

func TestTakePasswordUnsetsEnv(t *testing.T) {
	t.Setenv(agentapi.PasswordEnv, "s3cret")
	require.Equal(t, "s3cret", takePassword())
	_, ok := os.LookupEnv(agentapi.PasswordEnv)
	require.False(t, ok, "harness children must not inherit the password")
}

// The images cannot import these constants, so pin the values they bake in.
func TestTaskImageLayout(t *testing.T) {
	read := func(path string) string {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(b)
	}
	base := read("../../images/base/Dockerfile")
	require.Contains(t, base, "\nWORKDIR "+workspaceDir+"\n")
	require.Contains(t, base, "\nCOPY skills/ "+skillsDir+"/\n")
	require.Contains(t, read("../../images/fixture/Dockerfile"), "\nWORKDIR "+workspaceDir+"\n")
}
