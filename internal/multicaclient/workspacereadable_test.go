package multicaclient

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkspaceReadableOK(t *testing.T) {
	fx := newFixture(t)
	fx.workingAgentsStatus = 200
	fx.workingAgentsBody = `{"agents":[{"id":"a1"}]}`

	c := New(testConfig(fx.url()), nil)
	require.NoError(t, c.WorkspaceReadable(context.Background()))

	fx.mu.Lock()
	defer fx.mu.Unlock()
	require.Equal(t, 1, fx.workingAgentsCalls)
	require.Equal(t, "Bearer pat-token", fx.workingAgentsAuth)
	require.Equal(t, "ws-1", fx.workingAgentsWorkspace)
}

func TestWorkspaceReadableForbiddenOmitsBodyAndURL(t *testing.T) {
	fx := newFixture(t)
	fx.workingAgentsStatus = 403
	fx.workingAgentsBody = `{"error":"secret-pat-should-not-echo"}`

	c := New(testConfig(fx.url()), nil)
	err := c.WorkspaceReadable(context.Background())
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret-pat-should-not-echo")
	require.NotContains(t, err.Error(), fx.url())
	require.True(t, IsAccessLost(err))
}

func TestWorkspaceReadableTransportErrorOmitsURL(t *testing.T) {
	fx := newFixture(t)
	fx.s.Close() // connection refused

	c := New(testConfig(fx.url()), nil)
	err := c.WorkspaceReadable(context.Background())
	require.Error(t, err)
	require.NotContains(t, err.Error(), fx.url())
	require.True(t, strings.Contains(err.Error(), "transport failed"))
}
