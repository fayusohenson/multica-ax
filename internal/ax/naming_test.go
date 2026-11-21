package ax

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTaskName(t *testing.T) {
	t.Run("deterministic composition", func(t *testing.T) {
		got, err := TaskName("issue", "acme-foo-12")
		require.NoError(t, err)
		require.Equal(t, "multica-issue-acme-foo-12", got)
		again, err := TaskName("issue", "acme-foo-12")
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
				_, err := TaskName(tc.entityType, tc.entityID)
				require.Error(t, err)
			})
		}
	})

	t.Run("over-length gets deterministic hash suffix", func(t *testing.T) {
		got, err := TaskName("issue", strings.Repeat("a", 80))
		require.NoError(t, err)
		require.LessOrEqual(t, len(got), maxNameLength)
		require.NoError(t, ValidateTaskName(got), "suffixed name must be a valid label")
		require.Regexp(t, `^multica-issue-a+-[0-9a-f]{8}$`, got)

		other, err := TaskName("issue", strings.Repeat("a", 80)+"b")
		require.NoError(t, err)
		require.NotEqual(t, got, other)
	})
}

func TestValidateTaskName(t *testing.T) {
	valid := []string{"a", "multica-issue-42", "a-b-c", "xn--foo", strings.Repeat("a", 63)}
	for _, name := range valid {
		require.NoError(t, ValidateTaskName(name), name)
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
			require.Error(t, ValidateTaskName(tc.value))
		})
	}
}
