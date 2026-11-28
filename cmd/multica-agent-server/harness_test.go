//go:build !fixture

package main

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

func TestHarnessesMatchContract(t *testing.T) {
	require.Equal(t, agentapi.Harnesses(), slices.Sorted(maps.Keys(harnesses)))
}
