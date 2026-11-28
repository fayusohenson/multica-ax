package ax

import (
	"strings"
	"testing"

	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/stretchr/testify/require"
)

func TestTaskName(t *testing.T) {
	t.Run("deterministic composition", func(t *testing.T) {
		got, err := TaskName("rt1", "issue", "acme-foo-12")
		require.NoError(t, err)
		require.Equal(t, "multica-rt1-issue-acme-foo-12", got)
		again, err := TaskName("rt1", "issue", "acme-foo-12")
		require.NoError(t, err)
		require.Equal(t, got, again)
	})

	t.Run("reject-don't-sanitize", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			entityType string
			entityID   string
		}{
			{name: "uppercase", entityType: "Issue", entityID: "x"},
			{name: "underscore", entityType: "issue", entityID: "a_b"},
			{name: "slash", entityType: "issue", entityID: "owner/repo#12"},
			{name: "dot", entityType: "issue", entityID: "a.b"},
			{name: "empty entity ID", entityType: "issue", entityID: ""},
			{name: "empty entity type", entityType: "", entityID: "x"},
			{name: "leading dash", entityType: "issue", entityID: "-x"},
			{name: "trailing dash", entityType: "issue-", entityID: "x"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := TaskName("rt1", tc.entityType, tc.entityID)
				require.Error(t, err)
			})
		}
	})

	t.Run("over-length gets deterministic hash suffix", func(t *testing.T) {
		got, err := TaskName("rt1", "issue", strings.Repeat("a", 80))
		require.NoError(t, err)
		require.LessOrEqual(t, len(got), maxNameLength)
		require.NoError(t, ValidateName(got), "suffixed name must be a valid label")
		require.Regexp(t, `^multica-rt1-issue-a+-[0-9a-f]{8}$`, got)

		other, err := TaskName("rt1", "issue", strings.Repeat("a", 80)+"b")
		require.NoError(t, err)
		require.NotEqual(t, got, other)

		// AX persists task names, so the shortened form must not drift.
		got, err = TaskName("feb53fcb", "issue", "0b6f3c2e-8d4a-4f5e-9a1b-2c3d4e5f6a7b-follow-up-run")
		require.NoError(t, err)
		require.Equal(t, "multica-feb53fcb-issue-0b6f3c2e-8d4a-4f5e-9a1b-2c3d4e5-3b557ddb", got)
	})
}

// Two bridges on one workspace get distinct names for the same issue, and a
// bridge's names are stable; a UUID issue ID still fits without hashing.
func TestTaskNameRuntimeKey(t *testing.T) {
	const issue = "0b6f3c2e-8d4a-4f5e-9a1b-2c3d4e5f6a7b"
	a := identity.RuntimeKey("ws-1", "Multica AX")
	// Task names embed the key, so it must not drift across releases.
	require.Equal(t, "feb53fcb", a)
	for _, other := range []string{
		identity.RuntimeKey("ws-1", "Second"),
		identity.RuntimeKey("ws-2", "Multica AX"),
	} {
		require.NotEqual(t, a, other)
		x, err := TaskName(a, "issue", issue)
		require.NoError(t, err)
		y, err := TaskName(other, "issue", issue)
		require.NoError(t, err)
		require.NotEqual(t, x, y)
	}
	name, err := TaskName(a, "issue", issue)
	require.NoError(t, err)
	require.Equal(t, "multica-"+a+"-issue-"+issue, name)
	require.NoError(t, ValidateName(name))
}

func TestValidateName(t *testing.T) {
	valid := []string{"a", "multica-issue-42", "a-b-c", "xn--foo", strings.Repeat("a", 63)}
	for _, name := range valid {
		require.NoError(t, ValidateName(name), name)
	}
	invalid := []struct {
		name  string
		value string
	}{
		{name: "empty", value: ""},
		{name: "uppercase", value: "Multica"},
		{name: "dot", value: "a.b"},
		{name: "underscore", value: "a_b"},
		{name: "leading dash", value: "-a"},
		{name: "trailing dash", value: "a-"},
		{name: "too long", value: strings.Repeat("a", 64)},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, ValidateName(tc.value))
		})
	}
}
