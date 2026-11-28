package controller

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

// A status patch carries no resourceVersion, so a write between the read and
// the patch is not a conflict.
func TestUpdateStatusPatchSurvivesConcurrentWrite(t *testing.T) {
	ctx := context.Background()
	_, c := newTestReconciler(t, testProfileCR("main"))
	key := client.ObjectKey{Namespace: testNamespace, Name: "main"}
	var p multicavaxv1alpha1.MulticaAXProfile
	require.NoError(t, c.Get(ctx, key, &p))
	orig := p.DeepCopy()

	var other multicavaxv1alpha1.MulticaAXProfile
	require.NoError(t, c.Get(ctx, key, &other))
	other.Labels = map[string]string{"x": "y"}
	require.NoError(t, c.Update(ctx, &other))

	p.Status.Bridge = "workspace-1"
	require.NoError(t, updateStatus(ctx, c, orig, &p))
	require.NoError(t, c.Get(ctx, key, &other))
	require.Equal(t, "workspace-1", other.Status.Bridge)

	require.NoError(t, updateStatus(ctx, c, p.DeepCopy(), &p), "an unchanged status writes nothing")
}

func TestProfileGitCredentialsCondition(t *testing.T) {
	ctx := context.Background()
	secretName := config.GitCredentialRef(testNamespace, "main", "github.com").Secret
	gitSecret := func(name, value string) client.Object { return testSecret(name, map[string]string{"token": value}) }
	apiSecret := config.GitCredentialRef(testNamespace, "main", "api.github.com").Secret

	for _, tc := range []struct {
		name    string
		secrets []client.Object
		want    metav1.ConditionStatus
		reason  string
		message string
		requeue time.Duration
	}{
		{name: "configured", secrets: []client.Object{gitSecret(secretName, "cGF0"), gitSecret(apiSecret, "cGF0")},
			want: metav1.ConditionTrue, reason: multicavaxv1alpha1.ReasonConfigured, requeue: gitCredentialsResync},
		{name: "one exists, other anonymous", secrets: []client.Object{gitSecret(secretName, "cGF0")},
			want: metav1.ConditionTrue, reason: multicavaxv1alpha1.ReasonConfigured, message: "api.github.com clone anonymously", requeue: gitCredentialsResync},
		{name: "none exist", want: "", requeue: gitCredentialsResync},
		{name: "empty", secrets: []client.Object{gitSecret(secretName, "")},
			want: metav1.ConditionFalse, reason: multicavaxv1alpha1.ReasonPlaceholder, message: secretName, requeue: gitCredentialsResync},
		{name: "placeholder", secrets: []client.Object{gitSecret(secretName, kube.PlaceholderSecretValue), gitSecret(apiSecret, "cGF0")},
			want: metav1.ConditionFalse, reason: multicavaxv1alpha1.ReasonPlaceholder, message: secretName, requeue: gitCredentialsResync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := testProfileCR("main")
			_, c := newTestReconciler(t, append(tc.secrets, testBridge(), profile)...)
			pr := &MulticaAXProfileReconciler{Client: c, APIReader: c}
			key := client.ObjectKeyFromObject(profile)
			res, err := pr.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			require.NoError(t, err)
			var got multicavaxv1alpha1.MulticaAXProfile
			require.NoError(t, c.Get(ctx, key, &got))

			require.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, multicavaxv1alpha1.ConditionAccepted), "git credentials never affect Accepted")
			cond := meta.FindStatusCondition(got.Status.Conditions, multicavaxv1alpha1.ConditionGitCredentials)
			require.Equal(t, tc.requeue, res.RequeueAfter)
			if tc.want == "" {
				require.Nil(t, cond)
				return
			}
			require.NotNil(t, cond)
			require.Equal(t, tc.want, cond.Status)
			require.Equal(t, tc.reason, cond.Reason)
			require.Contains(t, cond.Message, tc.message)
		})
	}
}

func TestPatchStatusFieldKeepsInMemoryStatus(t *testing.T) {
	ctx := context.Background()
	r, c := newTestReconciler(t, testBridge())
	var br multicavaxv1alpha1.MulticaAXBridge
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(testBridge()), &br))
	br.Status.Runtimes = []multicavaxv1alpha1.BridgeRuntime{{Profile: "in-memory-only"}}

	require.NoError(t, r.patchStatusField(ctx, &br, func(b *multicavaxv1alpha1.MulticaAXBridge) { b.Status.CredentialNamespace = "creds" }))
	require.Equal(t, "creds", br.Status.CredentialNamespace)
	require.Len(t, br.Status.Runtimes, 1)

	var got multicavaxv1alpha1.MulticaAXBridge
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&br), &got))
	require.Equal(t, "creds", got.Status.CredentialNamespace)
	require.Empty(t, got.Status.Runtimes)
}
