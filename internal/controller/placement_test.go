package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/identity"
)

const workerNS = "multica-workers"

// remoteName is the worker name of testBridge in workerNS.
const remoteName = "multica-ax-multica-system-workspace-1-74342afa"

// withWorkerNamespace sets the class's workerNamespace and creates it.
func withWorkerNamespace(t *testing.T, c client.Client, ns string) {
	t.Helper()
	if ns != "" {
		createNamespace(t, c, ns)
	}
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.WorkerNamespace = ns })
}

func createNamespace(t *testing.T, c client.Client, name string) {
	t.Helper()
	err := c.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
	require.True(t, err == nil || apierrors.IsAlreadyExists(err), "create Namespace %s: %v", name, err)
}

func requireGone(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	err := c.Get(context.Background(), client.ObjectKeyFromObject(obj), obj)
	require.True(t, apierrors.IsNotFound(err), "%T %s/%s must be deleted", obj, obj.GetNamespace(), obj.GetName())
}

// workerObjects are the Deployment, ServiceAccount, Secrets and journal claim
// of a worker named name in ns.
func workerObjects(ns, name string) []client.Object {
	om := func(n string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: ns, Name: n} }
	return []client.Object{
		&appsv1.Deployment{ObjectMeta: om(name)},
		&corev1.ServiceAccount{ObjectMeta: om(name)},
		&corev1.Secret{ObjectMeta: om(name)},
		&corev1.Secret{ObjectMeta: om(configSecretName(name))},
		&corev1.PersistentVolumeClaim{ObjectMeta: om(journalClaimName(name))},
	}
}

// requireRevoked checks that a revocation deleted the worker named name in ns
// but kept its journal claim.
func requireRevoked(t *testing.T, c client.Client, ns, name string) {
	t.Helper()
	objs := workerObjects(ns, name)
	for _, obj := range objs[:len(objs)-1] {
		requireGone(t, c, obj)
	}
	claim := objs[len(objs)-1]
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(claim), claim), "revocation keeps the journal claim")
}

// Without a workerNamespace, or with the bridge's own, the worker is local.
func TestSameNamespaceRenderUnchanged(t *testing.T) {
	for _, ns := range []string{"", testNamespace} {
		class := testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) { c.Spec.WorkerNamespace = ns })
		br := testBridge()
		render, err := renderWorker(testInputs(class, br, testAdoption(), "digest"), imageDefaults{})
		require.NoError(t, err)
		encoded, err := json.Marshal(desiredDeployment(class, br, placement(class, br), render))
		require.NoError(t, err)
		sum := sha256.Sum256(encoded)
		require.Equal(t, "593f4e13e3bcebe7b5aac9105f870f2c7df2508800bebc873e73c702b1d1bb02", hex.EncodeToString(sum[:]), "workerNamespace %q", ns)
	}
}

func TestRemoteWorkerNames(t *testing.T) {
	class := testClass(func(c *multicavaxv1alpha1.MulticaAXBridgeClass) { c.Spec.WorkerNamespace = workerNS })
	bridge := func(ns, name string) *multicavaxv1alpha1.MulticaAXBridge {
		return testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Namespace, br.Name = ns, name })
	}
	a := placement(class, bridge("team-a", "workspace-1"))
	b := placement(class, bridge("team-b", "workspace-1"))
	const aName = "multica-ax-team-a-workspace-1-ac3575b2"
	require.Equal(t, workerPlacement{Namespace: workerNS, Name: aName, Remote: true}, a)
	require.Equal(t, "multica-ax-team-b-workspace-1-11570e4a", b.Name, "same-named bridges of different namespaces do not collide")
	require.Equal(t, "spiffe://cluster.local/ns/"+workerNS+"/sa/"+aName, a.spiffeID())
	require.Equal(t, a, placement(class, bridge("team-a", "workspace-1")), "naming is deterministic")

	for _, pair := range [][2]*multicavaxv1alpha1.MulticaAXBridge{
		{bridge("a", "b-x"), bridge("a-b", "x")},
		{bridge("a--b", "x"), bridge("a-b", "x")},
	} {
		x, y := placement(class, pair[0]), placement(class, pair[1])
		require.NotEqual(t, x.Name, y.Name, "%s/%s and %s/%s", pair[0].Namespace, pair[0].Name, pair[1].Namespace, pair[1].Name)
	}

	long := bridge(strings.Repeat("n", 40), strings.Repeat("b", 40))
	full := "multica-ax-" + long.Namespace + "-" + long.Name
	got := placement(class, long)
	require.Equal(t, full[:54]+"-0a6ba661", got.Name)
	require.Len(t, got.Name, 63)
	require.Equal(t, got, placement(class, long), "shortening is deterministic")
	require.LessOrEqual(t, len(got.configSecret()), 63)

	local := placement(class, bridge(workerNS, "workspace-1"))
	require.Equal(t, workerPlacement{Namespace: workerNS, Name: "multica-ax-workspace-1"}, local, "local names carry no hash")
}

func TestRemoteWorker(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)

	dep := workerDeployment(t, c, br)
	require.Equal(t, workerNS+"/"+remoteName, dep.Namespace+"/"+dep.Name)
	require.Empty(t, dep.OwnerReferences, "owner references cannot cross namespaces")
	require.Equal(t, br.Name, dep.Labels[bridgeLabel])
	require.Equal(t, testNamespace, dep.Labels[bridgeNamespaceLabel])
	require.Equal(t, testNamespace, dep.Spec.Selector.MatchLabels[bridgeNamespaceLabel], "selectors of same-named bridges must not overlap")
	require.Equal(t, dep.Spec.Selector.MatchLabels, dep.Spec.Template.Labels)
	pod := dep.Spec.Template.Spec
	require.Equal(t, remoteName, pod.ServiceAccountName)
	require.Equal(t, configSecretName(remoteName), pod.Volumes[0].Secret.SecretName)

	env := workerEnv(t, c, br)
	for _, name := range []string{tokenEnvName, serverKeyEnvName} {
		ref := env[name].ValueFrom.SecretKeyRef
		require.Equal(t, remoteName+"/"+name, ref.Name+"/"+ref.Key, "a pod reads Secrets only in its own namespace")
	}
	require.Equal(t, testNamespace, env["CREDENTIAL_NAMESPACE"].Value)

	var values corev1.Secret
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: workerNS, Name: remoteName}, &values))
	require.Equal(t, map[string][]byte{tokenEnvName: []byte("pat-123"), serverKeyEnvName: []byte(testServerKey)}, values.Data)
	require.Empty(t, values.OwnerReferences)
	require.Equal(t, testNamespace, values.Labels[bridgeNamespaceLabel])
	require.NotEmpty(t, workerConfig(t, c, br).Profiles)
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: workerNS, Name: remoteName}, &corev1.ServiceAccount{}))
	var pvc corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: workerNS, Name: journalClaimName(remoteName)}, &pvc))
	require.Empty(t, pvc.OwnerReferences)
	require.Equal(t, testNamespace, pvc.Labels[bridgeNamespaceLabel])

	var binding rbacv1.RoleBinding
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: workerName(br.Name)}, &binding))
	requireOwner(t, br, binding.OwnerReferences)
	require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: remoteName, Namespace: workerNS}}, binding.Subjects)

	got := currentBridge(t, c, br)
	require.Contains(t, got.Finalizers, workerFinalizer)
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: workerNS, Name: remoteName}, got.Status.WorkerDeployment)
	require.Equal(t, "spiffe://cluster.local/ns/"+workerNS+"/sa/"+remoteName, got.Status.WorkerSPIFFEID)
	status, err := json.Marshal(got.Status)
	require.NoError(t, err)
	require.NotContains(t, string(status), "pat-123")
	requireGone(t, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: workerName(br.Name)}})

	before := workerHash(t, c, br)
	require.NoError(t, c.Update(ctx, testSecret("workspace-server-key", map[string]string{"key": testServerKey + "-rotated"})))
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&values), &values))
	require.Equal(t, testServerKey+"-rotated", string(values.Data[serverKeyEnvName]), "the copy follows the source")
	require.NotEqual(t, before, workerHash(t, c, br), "a rotated Secret rolls the worker")
}

func TestRemoteWorkerPostgresDSN(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testSecret("journal-dsn", map[string]string{"url": "postgres://u:p@db/x"}))
	createNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.WorkerNamespace = workerNS
		class.Spec.Journal = &multicavaxv1alpha1.JournalSpec{
			Type:     multicavaxv1alpha1.JournalPostgres,
			Postgres: &multicavaxv1alpha1.PostgresJournal{URLSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "journal-dsn"}},
		}
	})
	reconcileOK(t, r, br)
	require.Equal(t, remoteName+"/"+postgresURLEnvName, workerEnv(t, c, br)[postgresURLEnvName].ValueFrom.SecretKeyRef.Name+"/"+postgresURLEnvName)
	var values corev1.Secret
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Namespace: workerNS, Name: remoteName}, &values))
	require.Equal(t, "postgres://u:p@db/x", string(values.Data[postgresURLEnvName]))
	requireGone(t, c, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: journalClaimName(remoteName)}})
}

// A deleted remote Deployment is recreated via its labels.
func TestRemoteWorkerDrift(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)

	dep := workerDeployment(t, c, br)
	require.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(br)}}, remoteBridge(ctx, dep))
	local := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Labels: managedLabels(br.Name)}}
	require.Empty(t, remoteBridge(ctx, local), "same-namespace workers are watched through their owner reference")

	require.NoError(t, c.Delete(ctx, dep))
	requireGone(t, c, dep)
	reconcileOK(t, r, br)
	workerDeployment(t, c, br)
}

func TestRemoteWorkerFinalizer(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)

	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	reconcileOK(t, r, br)
	for _, obj := range workerObjects(workerNS, remoteName) {
		requireGone(t, c, obj)
	}
	requireGone(t, c, br)
}

// The credential Role and RoleBinding in another namespace are found through
// status.credentialNamespace: moved with the class's credentialNamespace and
// deleted with the bridge, even without its class.
func TestCredentialNamespaceCleanup(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	reconcileOK(t, r, br)
	rbac := func(ns string) []client.Object {
		om := metav1.ObjectMeta{Namespace: ns, Name: credentialRoleName(br, ns)}
		return []client.Object{&rbacv1.Role{ObjectMeta: om}, &rbacv1.RoleBinding{ObjectMeta: om}}
	}
	require.Equal(t, "creds", currentBridge(t, c, br).Status.CredentialNamespace)
	for _, obj := range rbac("creds") {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	}

	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds-2" })
	optIn(t, c, "creds-2")
	reconcileOK(t, r, br)
	require.Equal(t, "creds-2", currentBridge(t, c, br).Status.CredentialNamespace)
	for _, obj := range rbac("creds") {
		requireGone(t, c, obj)
	}
	for _, obj := range rbac("creds-2") {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	}

	require.NoError(t, c.Delete(ctx, class))
	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	reconcileOK(t, r, br)
	requireGone(t, c, br)
	for _, obj := range rbac("creds-2") {
		requireGone(t, c, obj)
	}
}

// A bridge in the class's workerNamespace runs a local worker, but its Role in
// a remote credential namespace still needs the finalizer.
func TestLocalWorkerRemoteCredentialsFinalizer(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
	withWorkerNamespace(t, c, testNamespace)
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	reconcileOK(t, r, br)
	require.Equal(t, testNamespace, workerDeployment(t, c, br).Namespace)
	got := currentBridge(t, c, br)
	require.Equal(t, "creds", got.Status.CredentialNamespace)
	require.Contains(t, got.Finalizers, workerFinalizer)
	om := metav1.ObjectMeta{Namespace: "creds", Name: credentialRoleName(br, "creds")}
	rbac := []client.Object{&rbacv1.Role{ObjectMeta: om}, &rbacv1.RoleBinding{ObjectMeta: om}}
	for _, obj := range rbac {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	}

	revokeByLabel(t, c)
	reconcileOK(t, r, br)
	requireRevoked(t, c, testNamespace, workerName(br.Name))
	require.Contains(t, currentBridge(t, c, br).Finalizers, workerFinalizer)
	var keys []string
	r.APIReader = recordingReader{c, &keys}
	reconcileOK(t, r, br)
	require.Empty(t, keys, "the revocation reaches a steady state")

	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	reconcileOK(t, r, br)
	requireGone(t, c, br)
	for _, obj := range rbac {
		requireGone(t, c, obj)
	}
}

// The journal claim is recorded and deleted when the class switches to
// Postgres; a terminating claim holds the worker as Pending.
func TestJournalClaimLifecycle(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testSecret("journal-dsn", map[string]string{"url": "postgres://u:p@db/x"}))
	reconcileOK(t, r, br)
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: journalClaimName(workerName(br.Name))}}
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: claim.Namespace, Name: claim.Name}, currentBridge(t, c, br).Status.JournalClaim)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(claim), claim))
	updateObject(t, c, claim, func() { controllerutil.AddFinalizer(claim, "test/pvc-protection") })
	require.NoError(t, c.Delete(ctx, claim))
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"waiting for the previous PersistentVolumeClaim "+testNamespace+"/"+claim.Name+" to terminate")
	updateObject(t, c, claim, func() { controllerutil.RemoveFinalizer(claim, "test/pvc-protection") })
	reconcileOK(t, r, br)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(claim), claim), "the claim is recreated")
	require.Nil(t, claim.DeletionTimestamp)

	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.Journal = &multicavaxv1alpha1.JournalSpec{
			Type:     multicavaxv1alpha1.JournalPostgres,
			Postgres: &multicavaxv1alpha1.PostgresJournal{URLSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "journal-dsn"}},
		}
	})
	reconcileOK(t, r, br)
	requireGone(t, c, claim)
	require.Nil(t, currentBridge(t, c, br).Status.JournalClaim)
}

// Changing the worker namespace drains the old worker first.
func TestWorkerMoves(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)

	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	for _, obj := range workerObjects(testNamespace, workerName(br.Name))[:2] {
		requireGone(t, c, obj)
	}
	requireGone(t, c, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: configSecretName(workerName(br.Name))}})
	require.Equal(t, workerNS, workerDeployment(t, c, br).Namespace)
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: workerName(br.Name)}, &rbacv1.RoleBinding{}),
		"the credential Role stays in the credential namespace")

	// A finalizer stands in for the pods of a foreground deletion.
	old := workerDeployment(t, c, br)
	updateObject(t, c, old, func() { controllerutil.AddFinalizer(old, "test/pods") })
	withWorkerNamespace(t, c, "other-workers")
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
		"moving the worker to other-workers/"+remoteName+": waiting for the previous Deployment "+workerNS+"/"+remoteName)
	for _, obj := range workerObjects("other-workers", remoteName) {
		requireGone(t, c, obj)
	}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: workerNS, Name: remoteName}, &corev1.ServiceAccount{}),
		"the old worker keeps its identity while it drains")

	updateObject(t, c, old, func() { controllerutil.RemoveFinalizer(old, "test/pods") })
	reconcileOK(t, r, br)
	for _, obj := range workerObjects(workerNS, remoteName) {
		requireGone(t, c, obj)
	}
	require.Equal(t, "other-workers", workerDeployment(t, c, br).Namespace)

	withWorkerNamespace(t, c, "")
	reconcileOK(t, r, br)
	for _, obj := range workerObjects("other-workers", remoteName) {
		requireGone(t, c, obj)
	}
	requireOwner(t, br, workerDeployment(t, c, br).OwnerReferences)
	require.NotContains(t, currentBridge(t, c, br).Finalizers, workerFinalizer, "a same-namespace worker needs no finalizer")
}

func testNamespaceObject(labels map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace, Labels: labels}}
}

func TestAllowedBridgeNamespaces(t *testing.T) {
	selector := func(from multicavaxv1alpha1.NamespacesFrom) *multicavaxv1alpha1.AllowedBridgeNamespaces {
		return &multicavaxv1alpha1.AllowedBridgeNamespaces{From: from, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"multica-ax.dev/bridges": "true"}}}
	}
	for name, tc := range map[string]struct {
		allowed *multicavaxv1alpha1.AllowedBridgeNamespaces
		labels  map[string]string
		want    bool
	}{
		"unset":            {want: true},
		"all":              {allowed: selector(multicavaxv1alpha1.NamespacesFromAll), want: true},
		"selector matches": {allowed: selector(multicavaxv1alpha1.NamespacesFromSelector), labels: map[string]string{"multica-ax.dev/bridges": "true"}, want: true},
		"selector misses":  {allowed: selector(multicavaxv1alpha1.NamespacesFromSelector), labels: map[string]string{"team": "a"}},
	} {
		t.Run(name, func(t *testing.T) {
			br := testBridge()
			r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(tc.labels))
			class := testClass()
			updateObject(t, c, class, func() { class.Spec.AllowedBridgeNamespaces = tc.allowed })
			reconcileOK(t, r, br)
			if tc.want {
				workerDeployment(t, c, br)
				return
			}
			require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message,
				`spec.allowedBridgeNamespaces does not select namespace "multica-system"`)
			requireGone(t, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: workerName(br.Name)}})
		})
	}
}

// Relabelling a namespace out of the selector and back removes and restores its workers.
func TestBridgeNamespaceRevoked(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	other := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Name, br.Namespace = "elsewhere", "other" })
	ns := testNamespaceObject(map[string]string{"team": "a"})
	r, c := newTestReconciler(t, br, other, testProfileCR("main"), ns)
	createNamespace(t, c, workerNS)
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.WorkerNamespace = workerNS
		class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
			From:     multicavaxv1alpha1.NamespacesFromSelector,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
		}
	})
	reconcileOK(t, r, br)
	workerDeployment(t, c, br)

	updateObject(t, c, ns, func() { ns.Labels = map[string]string{"team": "b"} })
	var names []string
	for _, req := range requestsOf(listBridges(ctx, r.Client, ns.GetName())) {
		names = append(names, req.Name)
	}
	require.Equal(t, []string{br.Name}, names, "a namespace change requeues its bridges")

	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message, revokeScope(multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed))
	requireRevoked(t, c, workerNS, remoteName)
	got := currentBridge(t, c, br)
	require.Nil(t, got.Status.WorkerDeployment)
	require.Empty(t, got.Status.WorkerSPIFFEID)
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: workerNS, Name: journalClaimName(remoteName)}, got.Status.JournalClaim)
	require.Contains(t, got.Finalizers, workerFinalizer, "the kept remote journal claim needs finalize")

	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: journalClaimName(remoteName)}}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(claim), claim))
	kept := claim.UID

	updateObject(t, c, ns, func() { ns.Labels = map[string]string{"team": "a"} })
	reconcileOK(t, r, br)
	require.Equal(t, workerNS, workerDeployment(t, c, br).Namespace)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(claim), claim))
	require.Equal(t, kept, claim.UID, "the re-allowed worker reuses its journal")
}

// A managed bridge keeps its MulticaRuntimes next to its MulticaToken.
func TestManagedRemoteWorker(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	withWorkerNamespace(t, c, workerNS)
	readyWorker(t, r, c, br)
	reconcileOK(t, r, br)

	require.Equal(t, workerNS, workerDeployment(t, c, br).Namespace)
	require.Equal(t, remoteName, workerEnv(t, c, br)[tokenEnvName].ValueFrom.SecretKeyRef.Name)
	var values corev1.Secret
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: workerNS, Name: remoteName}, &values))
	require.Equal(t, "managed-pat", string(values.Data[tokenEnvName]))

	mrt := multicaRuntime(t, c, mainRuntime)
	requireOwner(t, br, mrt.GetOwnerReferences())
	daemon := identity.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main")
	setRuntimeStatus(t, c, mainRuntime, "rt-main", daemon, "opencode")
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
}

// A workerNamespace outside --watch-namespace is reported and no worker is created.
func TestWorkerNamespaceOutsideWatchNamespace(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	r.WatchNamespace = testNamespace
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message,
		`spec.workerNamespace "multica-workers" is outside the operator's --watch-namespace "multica-system"`)
	requireGone(t, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: remoteName}})

	cr := &MulticaAXBridgeClassReconciler{Client: c, BridgeImage: "bridge", WatchNamespace: testNamespace}
	_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: testClassName}})
	require.NoError(t, err)
	class := testClass()
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(class), class))
	require.Equal(t, metav1.ConditionFalse, class.Status.Conditions[0].Status)
	require.Contains(t, class.Status.Conditions[0].Message, "--watch-namespace")

	withWorkerNamespace(t, c, testNamespace)
	// The bridge now sits in the worker namespace, so its credentials must not.
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	reconcileOK(t, r, br)
	require.Equal(t, testNamespace, workerDeployment(t, c, br).Namespace)
}

func readyManagedRemoteWorker(t *testing.T, r *MulticaAXBridgeReconciler, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) {
	t.Helper()
	readyWorker(t, r, c, br)
	reconcileOK(t, r, br)
	daemon := identity.NativeDaemonID("ws-managed", config.DefaultBridgeName, "main")
	setRuntimeStatus(t, c, mainRuntime, "rt-main", daemon, "opencode")
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady)
}

// Labelled look-alikes outside the worker locations are never deleted.
func TestForeignLookalikeUntouched(t *testing.T) {
	ctx := context.Background()
	br := managedBridge()
	r, c := newTestReconciler(t, append(managedObjects(), br, testProfileCR("main"))...)
	withWorkerNamespace(t, c, workerNS)
	lookalike := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "unrelated", Name: remoteName, Labels: ownedLabels(br, "unrelated")}}
	require.NoError(t, c.Create(ctx, lookalike))
	readyManagedRemoteWorker(t, r, c, br)

	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	reconcileOK(t, r, br)
	requireGone(t, c, br)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(lookalike), lookalike))
}

// A location's Secrets are deleted even without its ServiceAccount.
func TestRemoveWorkerWithoutServiceAccount(t *testing.T) {
	for name, remove := range map[string]func(*testing.T, *MulticaAXBridgeReconciler, client.Client, *multicavaxv1alpha1.MulticaAXBridge){
		"finalize": func(t *testing.T, r *MulticaAXBridgeReconciler, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) {
			require.NoError(t, c.Delete(context.Background(), currentBridge(t, c, br)))
			reconcileOK(t, r, br)
			requireGone(t, c, br)
		},
		"revoke": func(t *testing.T, r *MulticaAXBridgeReconciler, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) {
			class := testClass()
			updateObject(t, c, class, func() {
				class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
					From:     multicavaxv1alpha1.NamespacesFromSelector,
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
				}
			})
			reconcileOK(t, r, br)
			requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed)
		},
	} {
		t.Run(name, func(t *testing.T) {
			br := testBridge()
			r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
			withWorkerNamespace(t, c, workerNS)
			reconcileOK(t, r, br)
			require.NoError(t, c.Delete(context.Background(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: remoteName}}))
			remove(t, r, c, br)
			requireRemoved(t, c, name)
		})
	}
}

// A recorded worker that lost its labels is reported and keeps the finalizer.
func TestUnlabelledRecordedWorker(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
	r.Client = labeledOnly{c}
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: remoteName}}
	updateObject(t, c, dep, func() { dep.Labels = nil })

	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
			From:     multicavaxv1alpha1.NamespacesFromSelector,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
		}
	})
	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message
	require.Contains(t, msg, "could not be removed: Deployment "+workerNS+"/"+remoteName+" exists and is not managed by this MulticaAXBridge; if it is the bridge's and lost its labels, re-add")
	require.NotContains(t, msg, "are deleted")
	got := currentBridge(t, c, br)
	require.Contains(t, got.Finalizers, workerFinalizer)
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: workerNS, Name: remoteName}, got.Status.WorkerDeployment)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), dep))
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: workerNS, Name: remoteName}, &corev1.Secret{}), "the worker's Secrets stay while it runs")

	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"lost its labels")
	require.Contains(t, currentBridge(t, c, br).Finalizers, workerFinalizer)

	updateObject(t, c, dep, func() { dep.Labels = ownedLabels(br, workerNS) })
	reconcileOK(t, r, br)
	requireGone(t, c, br)
	for _, obj := range workerObjects(workerNS, remoteName) {
		requireGone(t, c, obj)
	}
}

func TestManagedByBridgeNamespaceLabel(t *testing.T) {
	br := testBridge()
	om := metav1.ObjectMeta{Namespace: "elsewhere", Name: "x", Labels: managedLabels(br.Name)}
	for _, obj := range []client.Object{
		&appsv1.Deployment{ObjectMeta: *om.DeepCopy()},
		&corev1.ServiceAccount{ObjectMeta: *om.DeepCopy()},
		&corev1.Secret{ObjectMeta: *om.DeepCopy()},
		&rbacv1.Role{ObjectMeta: *om.DeepCopy()},
		&rbacv1.RoleBinding{ObjectMeta: *om.DeepCopy()},
	} {
		require.False(t, managedBy(obj, br), "%T without the bridge-namespace label", obj)
		obj.SetLabels(ownedLabels(br, "elsewhere"))
		require.True(t, managedBy(obj, br), "%T with it", obj)
	}
	other := om.DeepCopy()
	other.Labels[bridgeNamespaceLabel] = "other"
	require.False(t, managedBy(&rbacv1.Role{ObjectMeta: *other}, br), "another namespace's bridge")
}

// A missing workerNamespace is reported, and its creation requeues the bridges.
func TestWorkerNamespaceMissing(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	class := testClass()
	updateObject(t, c, class, func() { class.Spec.WorkerNamespace = workerNS })
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerNamespaceMissing).Message,
		`spec.workerNamespace "multica-workers" does not exist`)
	requireGone(t, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: remoteName}})

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: workerNS}}
	require.NoError(t, c.Create(ctx, ns))
	require.True(t, namespacePredicate.Create(event.CreateEvent{Object: ns}), "the Namespace watch passes creates")
	require.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(br)}}, r.namespaceBridges(ctx, ns))
	require.Empty(t, r.namespaceBridges(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}}))
	reconcileOK(t, r, br)
	require.Equal(t, workerNS, workerDeployment(t, c, br).Namespace)
}

// Finalizing needs only the recorded worker.
func TestFinalizeWithoutClassOrWorkerNamespace(t *testing.T) {
	ctx := context.Background()
	t.Run("class deleted", func(t *testing.T) {
		br := testBridge()
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		withWorkerNamespace(t, c, workerNS)
		reconcileOK(t, r, br)
		require.NoError(t, c.Delete(ctx, testClass()))
		require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
		reconcileOK(t, r, br)
		requireGone(t, c, br)
		for _, obj := range workerObjects(workerNS, remoteName) {
			requireGone(t, c, obj)
		}
	})
	t.Run("worker namespace deleted", func(t *testing.T) {
		br := testBridge()
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		withWorkerNamespace(t, c, workerNS)
		reconcileOK(t, r, br)
		// The fake client does not delete a Namespace's objects with it.
		for _, obj := range workerObjects(workerNS, remoteName) {
			require.NoError(t, c.Delete(ctx, obj))
		}
		require.NoError(t, c.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: workerNS}}))
		require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
		reconcileOK(t, r, br)
		requireGone(t, c, br)
	})
}

// A local worker gets no Secret copy; revoking deletes a stale one.
func TestRevokeLocalWorkerDeletesCopy(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
	reconcileOK(t, r, br)
	local := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: workerName(br.Name)}}
	requireGone(t, c, local)

	local.Labels = managedLabels(br.Name)
	local.Data = map[string][]byte{tokenEnvName: []byte("pat-123")}
	require.NoError(t, c.Create(ctx, local))
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
			From:     multicavaxv1alpha1.NamespacesFromSelector,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
		}
	})
	reconcileOK(t, r, br)
	requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed)
	requireRevoked(t, c, testNamespace, workerName(br.Name))
	require.NotContains(t, currentBridge(t, c, br).Finalizers, workerFinalizer, "a local claim is garbage collected with the bridge")
}

// A conflict names the owning bridge when its labels show one.
func TestWorkerConflictNamesOwner(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	foreign := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: workerName(br.Name), Labels: managedLabels("other")}}
	require.NoError(t, c.Create(ctx, foreign))
	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message
	require.Contains(t, msg, "belongs to MulticaAXBridge "+testNamespace+"/other")
	require.NotContains(t, msg, "re-add")

	updateObject(t, c, foreign, func() { foreign.Labels = nil })
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message,
		"if it is the bridge's and lost its labels, re-add")
}

// An owner in another namespace is logged, not shown to the bridge's tenant.
func TestWorkerConflictHidesOtherNamespace(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	labels := managedLabels("other")
	labels[bridgeNamespaceLabel] = "team-b"
	foreign := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: workerNS, Name: remoteName, Labels: labels}}
	require.NoError(t, c.Create(ctx, foreign))
	var logs bytes.Buffer
	_, err := r.Reconcile(ctrl.LoggerInto(ctx, zap.New(zap.WriteTo(&logs))), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonWorkerConflict).Message
	require.Contains(t, msg, "ServiceAccount "+workerNS+"/"+remoteName+" belongs to another MulticaAXBridge")
	require.NotContains(t, msg, "team-b")
	require.Contains(t, logs.String(), "team-b/other")
}

// A bridge in the worker namespace cannot keep its credentials there.
func TestBridgeInWorkerNamespace(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, testNamespace)
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message,
		`the bridge's credential namespace "multica-system"`)
	requireGone(t, c, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: workerName(br.Name)}})

	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	reconcileOK(t, r, br)
	require.Equal(t, testNamespace, workerDeployment(t, c, br).Namespace)

	elsewhere := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Namespace = "team-a" })
	class.Spec.CredentialNamespace = ""
	require.Error(t, checkCredentialNamespace(class, br))
	require.NoError(t, checkCredentialNamespace(class, elsewhere))
}

// A shared credential namespace without a workerNamespace refuses the bridge.
func TestSharedCredentialsNeedWorkerNamespace(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)

	class := testClass()
	updateObject(t, c, class, func() { class.Spec.CredentialNamespace = "creds" })
	optIn(t, c, "creds")
	reconcileOK(t, r, br)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message,
		`sets spec.credentialNamespace "creds" without spec.workerNamespace`)
	requireGone(t, c, dep)

	cr := &MulticaAXBridgeClassReconciler{Client: c, BridgeImage: "bridge"}
	_, err := cr.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: testClassName}})
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(class), class))
	require.Equal(t, metav1.ConditionFalse, class.Status.Conditions[0].Status)
	require.Contains(t, class.Status.Conditions[0].Message, "the platform must set spec.workerNamespace")

	inCreds := testBridge(func(br *multicavaxv1alpha1.MulticaAXBridge) { br.Namespace = "creds" })
	require.NoError(t, checkCredentialNamespace(class, inCreds), "a bridge in the credential namespace keeps it to itself")

	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	require.Equal(t, workerNS, workerDeployment(t, c, br).Namespace)
}

type failingCreate struct{ client.Client }

func (c failingCreate) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*appsv1.Deployment); ok {
		return errors.New("deployments unavailable")
	}
	return c.Client.Create(ctx, obj, opts...)
}

// The worker's place is recorded before creation, so a failed worker is still cleaned up.
func TestWorkerRecordedBeforeCreate(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	r.Client = failingCreate{c}
	for range 2 {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.ErrorContains(t, err, "deployments unavailable")
		require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: workerNS, Name: remoteName}, currentBridge(t, c, br).Status.WorkerDeployment)
	}
	for _, obj := range workerObjects(workerNS, remoteName)[1:] {
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	}

	require.NoError(t, c.Delete(ctx, testClass()))
	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	reconcileOK(t, r, br)
	requireGone(t, c, br)
	for _, obj := range workerObjects(workerNS, remoteName) {
		requireGone(t, c, obj)
	}
}

// watchedOnly hides other namespaces' Deployments and ServiceAccounts, as --watch-namespace does.
type watchedOnly struct {
	client.Client
	namespace string
}

func (c watchedOnly) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *appsv1.Deployment, *corev1.ServiceAccount:
		if key.Namespace != c.namespace {
			return fmt.Errorf("unable to get: %s because of unknown namespace for the cache", key)
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// A worker recorded outside the watched namespace is still deleted.
func TestRemoveWorkerOutsideWatchNamespace(t *testing.T) {
	for name, remove := range map[string]func(*testing.T, *MulticaAXBridgeReconciler, client.Client, *multicavaxv1alpha1.MulticaAXBridge){
		"finalize": func(t *testing.T, r *MulticaAXBridgeReconciler, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) {
			require.NoError(t, c.Delete(context.Background(), currentBridge(t, c, br)))
			reconcileOK(t, r, br)
			requireGone(t, c, br)
		},
		"revoke": func(t *testing.T, r *MulticaAXBridgeReconciler, c client.Client, br *multicavaxv1alpha1.MulticaAXBridge) {
			class := testClass()
			updateObject(t, c, class, func() {
				class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
					From:     multicavaxv1alpha1.NamespacesFromSelector,
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
				}
			})
			reconcileOK(t, r, br)
			require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message, revokeScope(multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed))
			require.Contains(t, currentBridge(t, c, br).Finalizers, workerFinalizer, "the kept remote journal claim needs finalize")
		},
	} {
		t.Run(name, func(t *testing.T) {
			br := testBridge()
			r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
			withWorkerNamespace(t, c, workerNS)
			reconcileOK(t, r, br)
			r.Client, r.WatchNamespace = watchedOnly{c, testNamespace}, testNamespace
			remove(t, r, c, br)
			requireRemoved(t, c, name)
		})
	}
}

// requireRemoved checks the remote worker after "finalize" or "revoke".
func requireRemoved(t *testing.T, c client.Client, how string) {
	t.Helper()
	if how == "revoke" {
		requireRevoked(t, c, workerNS, remoteName)
		return
	}
	for _, obj := range workerObjects(workerNS, remoteName) {
		requireGone(t, c, obj)
	}
}

// Deleting a bridge does not wait for its worker's pods.
func TestFinalizeDoesNotWaitForDeployment(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	// A finalizer stands in for the pods.
	dep := workerDeployment(t, c, br)
	updateObject(t, c, dep, func() { controllerutil.AddFinalizer(dep, "test/pods") })

	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Zero(t, res)
	requireGone(t, c, br)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), dep))
	require.NotNil(t, dep.DeletionTimestamp, "the Deployment's delete is issued")
	for _, obj := range workerObjects(workerNS, remoteName)[1:] {
		requireGone(t, c, obj)
	}
}

type recordingReader struct {
	client.Reader
	keys *[]string
}

func (r recordingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	*r.keys = append(*r.keys, fmt.Sprintf("%T %s", obj, key))
	return r.Reader.Get(ctx, key, obj, opts...)
}

// Other places are probed only when a worker is first placed remotely.
func TestSteadyStateDoesNotProbe(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	var keys []string
	r.APIReader = recordingReader{c, &keys}
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	require.NotEmpty(t, keys, "the first remote reconcile looks for a local worker")

	keys = nil
	reconcileOK(t, r, br)
	require.Empty(t, keys)
}

// A name-only status.workerDeployment is in the bridge's namespace.
func TestRecordedWorkerWithoutNamespace(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	got := currentBridge(t, c, br)
	got.Status.WorkerDeployment = &multicavaxv1alpha1.NamespacedObjectReference{Name: workerName(br.Name)}
	require.NoError(t, c.Status().Update(ctx, got))
	var keys []string
	r.APIReader = recordingReader{c, &keys}
	reconcileOK(t, r, br)
	require.Empty(t, keys, "the recorded worker is the current one")

	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	for _, key := range keys {
		require.NotContains(t, key, " /", "no namespace-less location is probed")
	}
	for _, obj := range workerObjects(testNamespace, workerName(br.Name))[:2] {
		requireGone(t, c, obj)
	}
	require.Equal(t, workerNS, workerDeployment(t, c, br).Namespace)
}

type failingStatus struct{ client.Client }

func (c failingStatus) Status() client.SubResourceWriter { return failingWriter{c.Client.Status()} }

type failingWriter struct{ client.SubResourceWriter }

func (failingWriter) Patch(context.Context, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
	return errors.New("status unavailable")
}

// A finalize that cannot report a stuck worker returns the error alone.
func TestFinalizeErrorHasNoResult(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	updateObject(t, c, dep, func() { dep.Labels = nil })
	require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
	r.Client = failingStatus{c}
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.ErrorContains(t, err, "status unavailable")
	require.Zero(t, res)
}

// revokeByLabel makes the class allow only namespaces labelled team=a.
func revokeByLabel(t *testing.T, c client.Client) {
	t.Helper()
	class := testClass()
	updateObject(t, c, class, func() {
		class.Spec.AllowedBridgeNamespaces = &multicavaxv1alpha1.AllowedBridgeNamespaces{
			From:     multicavaxv1alpha1.NamespacesFromSelector,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
		}
	})
}

// A revoked worker stays recorded while it drains; a re-allow waits for it.
func TestRevokeWaitsForDrain(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	ns := testNamespaceObject(map[string]string{"team": "a"})
	r, c := newTestReconciler(t, br, testProfileCR("main"), ns)
	withWorkerNamespace(t, c, workerNS)
	revokeByLabel(t, c)
	reconcileOK(t, r, br)
	// A finalizer stands in for the pods of a foreground deletion.
	old := workerDeployment(t, c, br)
	updateObject(t, c, old, func() {
		controllerutil.AddFinalizer(old, "test/pods")
		old.Annotations = map[string]string{"test/old": "true"}
	})

	updateObject(t, c, ns, func() { ns.Labels = map[string]string{"team": "b"} })
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, registrationPoll, res.RequeueAfter)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message,
		revokeScope(multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed)+"; waiting for "+workerNS+"/"+remoteName+" to terminate")
	got := currentBridge(t, c, br)
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: workerNS, Name: remoteName}, got.Status.WorkerDeployment)
	require.Contains(t, got.Finalizers, workerFinalizer)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(old), old))
	require.NotNil(t, old.DeletionTimestamp)

	updateObject(t, c, ns, func() { ns.Labels = map[string]string{"team": "a"} })
	for range 2 {
		res, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		require.Equal(t, registrationPoll, res.RequeueAfter)
		require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending).Message,
			"waiting for the previous Deployment "+workerNS+"/"+remoteName+" to terminate")
		dep := workerDeployment(t, c, br)
		require.Contains(t, dep.Annotations, "test/old", "no new Deployment while the old one drains")
		require.NotNil(t, dep.DeletionTimestamp)
	}

	updateObject(t, c, old, func() { controllerutil.RemoveFinalizer(old, "test/pods") })
	requireGone(t, c, old)
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	require.NotContains(t, dep.Annotations, "test/old")
	require.Nil(t, dep.DeletionTimestamp)
}

// Making the credential namespace the worker namespace removes the worker.
func TestBridgeMovedIntoWorkerNamespaceRevoked(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	reconcileOK(t, r, br)
	workerDeployment(t, c, br)

	withWorkerNamespace(t, c, testNamespace)
	reconcileOK(t, r, br)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec).Message
	require.Contains(t, msg, "the worker is removed because its Role would cover other bridges' Secrets; "+revokeScope(multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed))
	requireRevoked(t, c, testNamespace, workerName(br.Name))
	require.Nil(t, currentBridge(t, c, br).Status.WorkerDeployment)
}

// A completed revocation does not probe for the worker again.
func TestRevokedSteadyStateDoesNotProbe(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	revokeByLabel(t, c)
	var keys []string
	r.APIReader = recordingReader{c, &keys}
	reconcileOK(t, r, br)
	require.NotEmpty(t, keys, "the revocation looks for the worker")
	requireRevoked(t, c, workerNS, remoteName)

	keys = nil
	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	require.Equal(t, secretResync, res.RequeueAfter)
	require.Empty(t, keys)
	require.Contains(t, requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message, revokeScope(multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed))
}

// A revocation with nothing recorded has nothing to remove.
func TestLocalWorkerRecordedBeforeCreate(t *testing.T) {
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"))
	r.Client = failingCreate{c}
	_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.ErrorContains(t, err, "deployments unavailable")
	require.Equal(t, &multicavaxv1alpha1.NamespacedObjectReference{Namespace: testNamespace, Name: workerName(br.Name)},
		currentBridge(t, c, br).Status.WorkerDeployment)
}

// A recorded Deployment of another bridge is reported as theirs; a remote owner is only logged.
func TestRecordedWorkerOwnedByOtherBridge(t *testing.T) {
	ctx := context.Background()
	br := testBridge()
	r, c := newTestReconciler(t, br, testProfileCR("main"), testNamespaceObject(nil))
	withWorkerNamespace(t, c, workerNS)
	reconcileOK(t, r, br)
	dep := workerDeployment(t, c, br)
	labels := managedLabels("other")
	labels[bridgeNamespaceLabel] = "team-b"
	updateObject(t, c, dep, func() { dep.Labels = labels })

	revokeByLabel(t, c)
	var logs bytes.Buffer
	_, err := r.Reconcile(ctrl.LoggerInto(ctx, zap.New(zap.WriteTo(&logs))), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
	require.NoError(t, err)
	msg := requireReady(t, c, br, metav1.ConditionFalse, multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed).Message
	require.Contains(t, msg, "could not be removed: Deployment "+workerNS+"/"+remoteName+" belongs to another MulticaAXBridge")
	require.NotContains(t, msg, "lost its labels")
	require.NotContains(t, msg, "team-b")
	require.Contains(t, logs.String(), "team-b/other")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dep), dep))
	require.Nil(t, dep.DeletionTimestamp)
}

func deletePropagation(r *MulticaAXBridgeReconciler, c client.Client) map[string]metav1.DeletionPropagation {
	seen := map[string]metav1.DeletionPropagation{}
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, w client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				var o client.DeleteOptions
				o.ApplyOptions(opts)
				if o.PropagationPolicy != nil {
					seen[obj.GetNamespace()+"/"+obj.GetName()] = *o.PropagationPolicy
				}
			}
			return w.Delete(ctx, obj, opts...)
		},
	})
	return seen
}

// Moves and revocation wait for dependents; deleting the bridge does not.
func TestWorkerDeletePropagation(t *testing.T) {
	ctx := context.Background()
	remote := workerNS + "/" + remoteName

	t.Run("move", func(t *testing.T) {
		br := testBridge()
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		seen := deletePropagation(r, c)
		reconcileOK(t, r, br)
		withWorkerNamespace(t, c, workerNS)
		reconcileOK(t, r, br)
		require.Equal(t, metav1.DeletePropagationForeground, seen[testNamespace+"/"+workerName(br.Name)])
	})

	t.Run("revoke", func(t *testing.T) {
		br := testBridge()
		ns := testNamespaceObject(map[string]string{"team": "a"})
		r, c := newTestReconciler(t, br, testProfileCR("main"), ns)
		seen := deletePropagation(r, c)
		withWorkerNamespace(t, c, workerNS)
		revokeByLabel(t, c)
		reconcileOK(t, r, br)
		updateObject(t, c, ns, func() { ns.Labels = map[string]string{"team": "b"} })
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		require.Equal(t, metav1.DeletePropagationForeground, seen[remote])
	})

	t.Run("finalize", func(t *testing.T) {
		br := testBridge()
		r, c := newTestReconciler(t, br, testProfileCR("main"))
		seen := deletePropagation(r, c)
		withWorkerNamespace(t, c, workerNS)
		reconcileOK(t, r, br)
		require.NoError(t, c.Delete(ctx, currentBridge(t, c, br)))
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(br)})
		require.NoError(t, err)
		require.Equal(t, metav1.DeletePropagationBackground, seen[remote])
	})
}
