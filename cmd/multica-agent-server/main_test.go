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
