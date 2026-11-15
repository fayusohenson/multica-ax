package substrate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

func TestSanitizeSecretName(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    string // exact, when wantPrefix is false
		prefix  string
		changed bool
	}{
		{name: "already valid", in: "multica-default-git-github.com", want: "multica-default-git-github.com"},
		{name: "dots preserved", in: "a.b.c", want: "a.b.c"},
		{name: "uppercase", in: "Multica-Default", prefix: "multica-default-", changed: true},
		{name: "slash", in: "A/B", prefix: "a-b-", changed: true},
		{name: "runs collapse", in: "a///b", prefix: "a-b-", changed: true},
		{name: "trim edges", in: "..-a-b-..", prefix: "a-b-", changed: true},
		{name: "empty", in: "", prefix: "x-", changed: true},
		{name: "long", in: strings.Repeat("a", 300), prefix: strings.Repeat("a", 54) + "-", changed: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeSecretName(tc.in)
			require.LessOrEqual(t, len(got), 253)
			if !tc.changed {
				require.Equal(t, tc.want, got)
				return
			}
			require.True(t, strings.HasPrefix(got, tc.prefix), "got %q, want prefix %q", got, tc.prefix)
			// Deterministic across calls.
			require.Equal(t, got, SanitizeSecretName(tc.in))
		})
	}
}

func TestSanitizeSecretNameTruncationEmitsValidLabels(t *testing.T) {
	t.Run("long single token", func(t *testing.T) {
		in := strings.Repeat("a", 300)
		got := SanitizeSecretName(in)
		require.LessOrEqual(t, len(got), 253)
		labels := strings.Split(got, ".")
		require.Len(t, labels, 1)
		require.LessOrEqual(t, len(labels[0]), 63)
		require.Regexp(t, `^a+-[0-9a-f]{8}$`, got)
		require.Equal(t, got, SanitizeSecretName(in))
	})

	t.Run("long multi-label", func(t *testing.T) {
		in := strings.Repeat("a", 200) + "." + strings.Repeat("b", 200)
		got := SanitizeSecretName(in)
		require.LessOrEqual(t, len(got), 253)
		labels := strings.Split(got, ".")
		require.Len(t, labels, 2)
		for _, label := range labels {
			require.NotEmpty(t, label)
			require.LessOrEqual(t, len(label), 63)
		}
		// The deterministic hash suffix stays inside the final label.
		require.Regexp(t, `^b+-[0-9a-f]{8}$`, labels[len(labels)-1])
		require.Equal(t, got, SanitizeSecretName(in))
	})
}

func TestSanitizeSecretNameDistinguishesCollisions(t *testing.T) {
	a := SanitizeSecretName("A/B")
	b := SanitizeSecretName("a-b")
	require.NotEqual(t, a, b, "sanitized names that changed carry a hash suffix")
	require.Equal(t, "a-b", b, "an already-valid name is unchanged")

	// Shortening is also a normalization: 70 and 63 "a"s must not collide.
	long := SanitizeSecretName(strings.Repeat("a", 70))
	fits := SanitizeSecretName(strings.Repeat("a", 63))
	require.NotEqual(t, fits, long)
	require.Regexp(t, `^a+-[0-9a-f]{8}$`, long)
	require.LessOrEqual(t, len(strings.Split(long, ".")[0]), 63)
}

// Empty labels are invalid in a DNS-1123 subdomain, so repeated dots collapse.
func TestSanitizeSecretNameCollapsesRepeatedDots(t *testing.T) {
	got := SanitizeSecretName("a..b")
	require.NotEqual(t, "a..b", got)
	require.Regexp(t, `^a\.b-[0-9a-f]{8}$`, got)
}

func TestCredentialRefs(t *testing.T) {
	git := GitCredentialRef("creds", "default", "github.com")
	require.Equal(t, CredentialRef{Namespace: "creds", Secret: "multica-default-git-github.com", Key: "token"}, git)

	model := ModelCredentialRef("creds", "Default Profile")
	require.Equal(t, "creds", model.Namespace)
	require.Equal(t, "token", git.Key)
	require.Equal(t, "api-key", model.Key)
	require.True(t, strings.HasPrefix(model.Secret, "multica-default-profile-model-"))

	task := TaskTokenCredentialRef("creds", "multica-issue-issue-1")
	require.Equal(t, CredentialRef{
		Namespace: "creds",
		Secret:    "multica-task-token-multica-issue-issue-1",
		Key:       "token",
	}, task)
}

func TestEgressHostFromURL(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"https://multica.example.com", "multica.example.com"},
		{"https://multica.example.com:8443/api", "multica.example.com"},
		{"  https://Multica.Example.COM/path  ", "multica.example.com"},
		{"", ""},
		{"://bad", ""},
		{"not a url", ""},
	}
	for _, tc := range tests {
		require.Equal(t, tc.want, EgressHostFromURL(tc.in), "EgressHostFromURL(%q)", tc.in)
	}
}

func TestModelHost(t *testing.T) {
	require.Equal(t, "api.anthropic.com", ModelHost(config.Profile{ModelProvider: "anthropic"}))
	require.Equal(t, "custom.example.com", ModelHost(config.Profile{ModelProvider: "custom.example.com"}))
	require.Empty(t, ModelHost(config.Profile{ModelProvider: "unknownvendor"}))
	require.Empty(t, ModelHost(config.Profile{}))
}
