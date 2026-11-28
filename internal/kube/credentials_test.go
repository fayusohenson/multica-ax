package kube

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestCredentialsRoundTrip(t *testing.T) {
	c := NewK8sCredentials(fake.NewClientset())
	ctx := context.Background()

	_, err := c.GetSecret(ctx, "creds", "git-token", "token")
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "first"))
	v, err := c.GetSecret(ctx, "creds", "git-token", "token")
	require.NoError(t, err)
	require.Equal(t, "first", v)

	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "second"))
	v, err = c.GetSecret(ctx, "creds", "git-token", "token")
	require.NoError(t, err)
	require.Equal(t, "second", v)

	_, err = c.GetSecret(ctx, "creds", "git-token", "other")
	require.ErrorIs(t, err, ErrSecretKeyMissing)

	require.NoError(t, c.DeleteSecret(ctx, "creds", "git-token"))
	require.NoError(t, c.DeleteSecret(ctx, "creds", "git-token"))
	_, err = c.GetSecret(ctx, "creds", "git-token", "token")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestEnsureSecretIfKeyAbsent(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "creds"},
		Data:       map[string][]byte{"real": []byte("value")},
	})
	c := NewK8sCredentials(cs)

	existing, present, err := c.EnsureSecretIfKeyAbsent(ctx, "creds", "s", "real", "placeholder")
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "value", existing)

	_, present, err = c.EnsureSecretIfKeyAbsent(ctx, "creds", "s", "new", "placeholder")
	require.NoError(t, err)
	require.False(t, present)

	_, present, err = c.EnsureSecretIfKeyAbsent(ctx, "creds", "absent", "token", "placeholder")
	require.NoError(t, err)
	require.False(t, present)

	for _, tc := range []struct{ name, key, want string }{
		{"s", "real", "value"},
		{"s", "new", "placeholder"},
		{"absent", "token", "placeholder"},
	} {
		v, err := c.GetSecret(ctx, "creds", tc.name, tc.key)
		require.NoError(t, err)
		require.Equal(t, tc.want, v, "%s/%s", tc.name, tc.key)
	}
}

// A lost Update race is retried against fresh state rather than failing.
func TestEnsureSecretRetriesConflict(t *testing.T) {
	cs := fake.NewClientset(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "creds"}})
	conflicts := 0
	cs.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		conflicts++
		if conflicts == 1 {
			return true, nil, k8serrors.NewConflict(schema.GroupResource{Resource: "secrets"}, "s", errors.New("concurrent write"))
		}
		return false, nil, nil
	})
	c := NewK8sCredentials(cs)

	require.NoError(t, c.EnsureSecret(context.Background(), "creds", "s", "token", "v"))
	require.Equal(t, 2, conflicts)
	v, err := c.GetSecret(context.Background(), "creds", "s", "token")
	require.NoError(t, err)
	require.Equal(t, "v", v)
}

func TestGetSecretWithAnnotations(t *testing.T) {
	ann := map[string]string{AllowedNamespacesAnnotation: "team-a"}
	c := NewK8sCredentials(fake.NewClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "creds", Annotations: ann},
		Data:       map[string][]byte{"api-key": []byte("v")},
	}))
	v, got, err := c.GetSecretWithAnnotations(context.Background(), "creds", "s", "api-key")
	require.NoError(t, err)
	require.Equal(t, "v", v)
	require.Equal(t, ann, got)
	_, _, err = c.GetSecretWithAnnotations(context.Background(), "creds", "missing", "api-key")
	require.ErrorIs(t, err, ErrNotFound)
}
