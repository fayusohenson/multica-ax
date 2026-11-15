package substrate

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/fayusohenson/multica-substrate/internal/config"
	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

// adapterWithControl serves fc over a local gRPC server and dials a new
// adapter against it. It accepts any ateapi.ControlServer implementation, so
// the specialized fakes (existingPolicyControl, tokenObservingControl, …) can
// use it too.
func adapterWithControl(t *testing.T, fc ateapi.ControlServer) *adapter {
	t.Helper()
	lis := startFakeServer(t, fc)
	cfg := config.Config{}
	cfg.Substrate.APIEndpoint = lis.Addr().String()
	cfg.Substrate.Atespace = "multica"
	c, err := NewAdapter(cfg, WithInsecureGRPC())
	require.NoError(t, err)
	a, ok := c.(*adapter)
	require.True(t, ok)
	t.Cleanup(func() { _ = a.Close() })
	return a
}

// A Get→Update Conflict must retry (merged against fresh state), never hard-fail; token blanking must not silently keep the old token.
func TestEnsureSecretRetriesConflict(t *testing.T) {
	cs := fake.NewSimpleClientset()
	c := NewK8sCredentials(cs)
	ctx := context.Background()

	// Seed the Secret so the update path runs.
	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "initial"))

	var conflicts atomic.Int32
	cs.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if conflicts.Add(1) == 1 {
			return true, nil, k8serrors.NewConflict(
				schema.GroupResource{Resource: "secrets"}, "git-token", errors.New("concurrent write"))
		}
		return false, nil, nil
	})

	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "value"))
	require.EqualValues(t, 2, conflicts.Load(), "the first update conflicts, the retry succeeds")

	v, err := c.GetSecret(ctx, "creds", "git-token", "token")
	require.NoError(t, err)
	require.Equal(t, "value", v)
}

// AlreadyExists from a concurrent create must re-Get and merge.
func TestEnsureSecretCreateRaceFallsThroughToUpdate(t *testing.T) {
	cs := fake.NewSimpleClientset()
	var injected atomic.Bool
	cs.PrependReactor("create", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if injected.CompareAndSwap(false, true) {
			competing := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "git-token", Namespace: "creds"},
				Data:       map[string][]byte{"other-key": []byte("other-value")},
			}
			require.NoError(t, cs.Tracker().Add(competing))
			return true, nil, k8serrors.NewAlreadyExists(
				schema.GroupResource{Resource: "secrets"}, "git-token")
		}
		return false, nil, nil
	})
	c := NewK8sCredentials(cs)
	ctx := context.Background()

	require.NoError(t, c.EnsureSecret(ctx, "creds", "git-token", "token", "mine"))

	secret, err := cs.CoreV1().Secrets("creds").Get(ctx, "git-token", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []byte("mine"), secret.Data["token"])
	require.Equal(t, []byte("other-value"), secret.Data["other-key"],
		"the concurrent writer's key must be preserved")
}

// A real credential written concurrently (AlreadyExists from a racing create)
// must never be clobbered by the placeholder: the existing key is left as-is.
func TestEnsureSecretIfKeyAbsentDoesNotClobberConcurrentValue(t *testing.T) {
	cs := fake.NewSimpleClientset()
	var injected atomic.Bool
	cs.PrependReactor("create", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if injected.CompareAndSwap(false, true) {
			competing := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "git-token", Namespace: "creds"},
				Data:       map[string][]byte{"token": []byte("real-pat")},
			}
			require.NoError(t, cs.Tracker().Add(competing))
			return true, nil, k8serrors.NewAlreadyExists(
				schema.GroupResource{Resource: "secrets"}, "git-token")
		}
		return false, nil, nil
	})
	c := NewK8sCredentials(cs)
	ctx := context.Background()

	existing, present, err := c.EnsureSecretIfKeyAbsent(ctx, "creds", "git-token", "token", PlaceholderSecretValue)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "real-pat", existing, "the concurrent real value must be reported, not overwritten")

	v, err := c.GetSecret(ctx, "creds", "git-token", "token")
	require.NoError(t, err)
	require.Equal(t, "real-pat", v, "the concurrent real value must survive")
}

// A Conflict from Update must retry against the fresh state; other keys are preserved.
func TestEnsureSecretIfKeyAbsentRetriesConflict(t *testing.T) {
	cs := fake.NewSimpleClientset()
	require.NoError(t, cs.Tracker().Add(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "git-token", Namespace: "creds"},
		Data:       map[string][]byte{"other-key": []byte("other-value")},
	}))
	var conflicts atomic.Int32
	cs.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if conflicts.Add(1) == 1 {
			return true, nil, k8serrors.NewConflict(
				schema.GroupResource{Resource: "secrets"}, "git-token", errors.New("concurrent write"))
		}
		return false, nil, nil
	})
	c := NewK8sCredentials(cs)
	ctx := context.Background()

	existing, present, err := c.EnsureSecretIfKeyAbsent(ctx, "creds", "git-token", "token", "placeholder")
	require.NoError(t, err)
	require.False(t, present)
	require.Empty(t, existing)
	require.EqualValues(t, 2, conflicts.Load(), "the first update conflicts, the retry succeeds")

	secret, err := cs.CoreV1().Secrets("creds").Get(ctx, "git-token", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []byte("placeholder"), secret.Data["token"])
	require.Equal(t, []byte("other-value"), secret.Data["other-key"], "other keys are preserved")
}

// AlreadyExists re-reads the winner; an identical template is success.
func TestAdapterEnsureTemplateCreateRaceIdentical(t *testing.T) {
	tpl, err := buildTemplate("multica", sampleSpec())
	require.NoError(t, err)

	fc := &fakeControl{
		UnimplementedControlServer:  ateapi.UnimplementedControlServer{},
		existingTemplate:            cloneTemplate(tpl),
		createTemplateAlreadyExists: true,
	}
	a := adapterWithControl(t, fc)

	require.NoError(t, a.EnsureTemplate(context.Background(), sampleSpec()))
	require.Len(t, fc.templates, 1, "create attempted once")
	require.Len(t, fc.gotTemplates, 2, "get before create and get after AlreadyExists")
}

func TestAdapterEnsureTemplateCreateRaceDrift(t *testing.T) {
	tpl, err := buildTemplate("multica", sampleSpec())
	require.NoError(t, err)
	drifted := cloneTemplate(tpl)
	drifted.Containers[0].Image = "ghcr.io/other/opencode:dev@sha256:" + sampleDigest

	fc := &fakeControl{
		UnimplementedControlServer:  ateapi.UnimplementedControlServer{},
		existingTemplate:            drifted,
		createTemplateAlreadyExists: true,
	}
	a := adapterWithControl(t, fc)

	err = a.EnsureTemplate(context.Background(), sampleSpec())
	var drift *ErrTemplateDrift
	require.ErrorAs(t, err, &drift)
	require.Contains(t, drift.Fields, "image")
}

// TestAdapterEnsureEgressPolicyCreateRaceUpdatesWinner: when the create loses
// a race, the winner's policy must be updated with its uid/version
// preconditions (mirroring namespacepolicy.go's fall-through).
func TestAdapterEnsureEgressPolicyCreateRaceUpdatesWinner(t *testing.T) {
	winner := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: "default", Uid: "winner-uid", Version: 3},
		Rules: []*ateapi.EgressRule{{Https: &ateapi.HttpsRule{
			Hostnames: []string{"old.example.com"},
			Effects: &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{
				Header: "Authorization",
			}}},
		}}},
	}
	fc := &fakeControl{
		UnimplementedControlServer: ateapi.UnimplementedControlServer{},
		existingPolicy:             winner,
		policyCreateAlreadyExists:  true,
	}
	a := adapterWithControl(t, fc)

	rules := []EgressRule{{
		Hostnames:     []string{"github.com"},
		Header:        "Authorization",
		Prefix:        "Basic ",
		CredentialURI: "ate-secret://k8s.io/default/ns/s/k",
	}}
	require.NoError(t, a.EnsureEgressPolicy(context.Background(), "a1", rules))

	require.Len(t, fc.policyUpdates, 1, "the winning policy must be updated, not left stale")
	up := fc.policyUpdates[0]
	require.Equal(t, "winner-uid", up.EgressPolicy.Metadata.Uid)
	require.Equal(t, int64(3), up.EgressPolicy.Metadata.Version)
	require.Equal(t, []string{"github.com"}, up.EgressPolicy.Rules[0].Https.Hostnames)
}

// A version Conflict (codes.Aborted) from Update must re-Get the winner and
// retry against its fresh uid/version, never hard-fail the run.
func TestAdapterEnsureEgressPolicyUpdateConflictRetries(t *testing.T) {
	fc := &conflictPolicyControl{
		UnimplementedControlServer: ateapi.UnimplementedControlServer{},
	}
	a := adapterWithControl(t, fc)

	rules := []EgressRule{{
		Hostnames:     []string{"github.com"},
		Header:        "Authorization",
		Prefix:        "Basic ",
		CredentialURI: "ate-secret://k8s.io/default/ns/s/k",
	}}
	require.NoError(t, a.EnsureEgressPolicy(context.Background(), "a1", rules))

	require.Len(t, fc.updateCalls, 2, "the first update conflicts, the retry succeeds")
	// The retried update must carry the fresh uid/version from the re-Get.
	require.Equal(t, "winner-uid", fc.updateCalls[1].EgressPolicy.Metadata.Uid)
	require.Equal(t, int64(4), fc.updateCalls[1].EgressPolicy.Metadata.Version)
}

// A read failure during the conflict retry must surface instead of being
// retried blindly.
func TestAdapterEnsureEgressPolicyUpdateConflictReGetFails(t *testing.T) {
	fc := &conflictPolicyControl{
		UnimplementedControlServer: ateapi.UnimplementedControlServer{},
		getErr:                     status.Error(codes.Unavailable, "read failed"),
	}
	a := adapterWithControl(t, fc)

	rules := []EgressRule{{
		Hostnames:     []string{"github.com"},
		Header:        "Authorization",
		Prefix:        "Basic ",
		CredentialURI: "ate-secret://k8s.io/default/ns/s/k",
	}}
	err := a.EnsureEgressPolicy(context.Background(), "a1", rules)
	require.Error(t, err)
	require.ErrorContains(t, err, "read failed")
	require.Len(t, fc.updateCalls, 1, "the retry stops at the failed re-Get")
}

// conflictPolicyControl serves an existing policy whose Update conflicts once
// (a concurrent writer bumped the version) and then succeeds. getErr, when
// set, makes Get fail once the update has conflicted (the retry's re-Get).
type conflictPolicyControl struct {
	ateapi.UnimplementedControlServer
	updateCalls []*ateapi.UpdateActorEgressPolicyRequest
	getErr      error
}

func (f *conflictPolicyControl) GetActorEgressPolicy(_ context.Context, _ *ateapi.GetActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	if len(f.updateCalls) >= 1 && f.getErr != nil {
		return nil, f.getErr
	}
	// The version bumps per Get, so the retried update must carry the fresh one.
	return &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "multica", Name: "default", Uid: "winner-uid", Version: int64(3 + len(f.updateCalls))},
	}, nil
}

func (f *conflictPolicyControl) UpdateActorEgressPolicy(_ context.Context, req *ateapi.UpdateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	f.updateCalls = append(f.updateCalls, req)
	if len(f.updateCalls) == 1 {
		return nil, status.Error(codes.Aborted, "version conflict")
	}
	return req.EgressPolicy, nil
}

func TestAdapterCreateActorRaceSameTemplate(t *testing.T) {
	fc := &fakeControl{
		UnimplementedControlServer: ateapi.UnimplementedControlServer{},
		existingActor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: "multica", Name: "a1"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "multica", Name: "opencode"},
		},
		createActorAlreadyExists: true,
	}
	a := adapterWithControl(t, fc)

	require.NoError(t, a.CreateActor(context.Background(), "a1", "opencode"))
	require.Len(t, fc.created, 1)
}

func TestAdapterCreateActorRaceDifferentTemplate(t *testing.T) {
	fc := &fakeControl{
		UnimplementedControlServer: ateapi.UnimplementedControlServer{},
		existingActor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: "multica", Name: "a1"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "multica", Name: "wrong-tpl"},
		},
		createActorAlreadyExists: true,
	}
	a := adapterWithControl(t, fc)

	err := a.CreateActor(context.Background(), "a1", "opencode")
	require.Error(t, err)
	require.Contains(t, err.Error(), "wrong-tpl")
	require.NotErrorIs(t, err, &ErrTemplateDrift{})
}

// Misnamed keys must hard-fail: a silently empty policy update would delete every other atespace's grants.
func TestNamespacePolicyRejectsMisnamedKeys(t *testing.T) {
	docs := []string{
		// Top-level key misspelled.
		"policys:\n- atespace: ate\n  allowedNamespaces:\n  - ns\n",
		// Entry-level atespace key misspelled.
		"policies:\n- atespacee: ate\n  allowedNamespaces:\n  - ns\n",
		// allowedNamespaces misspelled.
		"policies:\n- atespace: ate\n  allowednamespaces:\n  - ns\n",
	}
	for _, doc := range docs {
		cs := fake.NewSimpleClientset(policyConfigMap(t, doc))
		p := NewK8sNamespacePolicy(cs, namespacePolicyNamespace)

		_, err := p.Allowed(context.Background(), "ate")
		require.Error(t, err, doc)
		require.Contains(t, err.Error(), "unparseable", doc)

		err = p.EnsureAllowed(context.Background(), "ate", "creds")
		require.Error(t, err, doc)

		cm, getErr := cs.CoreV1().ConfigMaps(namespacePolicyNamespace).Get(context.Background(), namespacePolicyConfigMap, metav1.GetOptions{})
		require.NoError(t, getErr)
		require.Equal(t, doc, cm.Data[namespacePolicyKey], "the misnamed document must not be overwritten")
	}
}

// Router credentials attach to every request; absolute URLs to other hosts must never be sent.
func TestRouterTransportRejectsForeignHost(t *testing.T) {
	clearRouterTLSEnv(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, err := NewActorHTTPClient(routerCfg(srv.URL), "a1", "", "")
	require.NoError(t, err)

	req, err := http.NewRequest(http.MethodGet, "http://attacker.example/steal", nil)
	require.NoError(t, err)
	_, err = client.Do(req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not match the router endpoint host")
	require.Zero(t, hits.Load(), "the request must not be sent to the foreign host")

	// Absolute URL to the router base still works.
	req, err = http.NewRequest(http.MethodGet, srv.URL+"/", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)

	req, err = http.NewRequest(http.MethodGet, "/session/abc", nil)
	require.NoError(t, err)
	resp, err = client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, int32(2), hits.Load())
}

func TestBuildTemplateSortsEnvDeterministically(t *testing.T) {
	spec := sampleSpec()
	spec.Env = map[string]string{"ZEBRA": "z", "ALPHA": "a", "MIDDLE": "m"}
	tpl, err := buildTemplate("multica", spec)
	require.NoError(t, err)
	env := tpl.Containers[0].Env
	require.Len(t, env, 3)
	require.Equal(t, []string{"ALPHA", "MIDDLE", "ZEBRA"},
		[]string{env[0].Name, env[1].Name, env[2].Name})
}

func TestEnsureSecretConflictExhaustion(t *testing.T) {
	cs := fake.NewSimpleClientset()
	require.NoError(t, cs.Tracker().Add(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "git-token", Namespace: "creds"},
		Data:       map[string][]byte{"token": []byte("old")},
	}))
	var conflicts atomic.Int32
	cs.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		conflicts.Add(1)
		return true, nil, k8serrors.NewConflict(
			schema.GroupResource{Resource: "secrets"}, "git-token", errors.New("always conflicting"))
	})
	c := NewK8sCredentials(cs)

	err := c.EnsureSecret(context.Background(), "creds", "git-token", "token", "new")
	require.Error(t, err)
	require.Contains(t, err.Error(), "conflict")
	require.LessOrEqual(t, conflicts.Load(), int32(10), "retries must be bounded")
}
