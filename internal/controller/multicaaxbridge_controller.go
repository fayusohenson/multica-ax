package controller

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	klabels "k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/loopback"
	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

// conditionError is a user-fixable input error, reported on the Ready
// condition. The running worker is left alone unless Revoke is set.
type conditionError struct {
	Reason  string
	Message string
	Revoke  bool
}

func (e *conditionError) Error() string { return e.Message }

func conditionErrorf(reason, format string, args ...any) error {
	return &conditionError{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

func isConditionError(err error) bool {
	_, ok := errors.AsType[*conditionError](err)
	return ok
}

// MulticaAXBridgeReconciler renders one worker Deployment and config Secret
// per MulticaAXBridge.
type MulticaAXBridgeReconciler struct {
	client.Client
	// APIReader reads uncached, past the manager's label-filtered cache.
	APIReader client.Reader
	Scheme    *runtime.Scheme

	// BridgeImage and DefaultTaskImage are overridden by a class's
	// spec.bridge.image and spec.tasks.image.
	BridgeImage      string
	DefaultTaskImage string
	NewRuntimeAPI    func(serverURL, token string) RuntimeAPI

	NamespacePolicy    kube.NamespacePolicy
	ProviderRestarter  kube.DeploymentRestarter
	CredentialProvider types.NamespacedName
	// PolicyReadOnly is for a policy that Helm or GitOps owns.
	PolicyReadOnly bool
	// WatchNamespace is the manager's --watch-namespace; empty watches all.
	WatchNamespace string
	// shortcut: in memory, so a restart that failed before the operator
	// restarted is not retried; persist it on the provider if that matters.
	providerRestartPending atomic.Bool
}

const registrationPoll = 10 * time.Second

// secretResync picks up changes to referenced Secrets, which are read
// uncached and not watched, and a deleted config Secret.
const secretResync = time.Minute

// workerContainer names the bridge container in the worker pod.
const workerContainer = "bridge"

// requeueAfter is soon for what another controller or the worker is expected
// to clear, else secretResync.
func requeueAfter(reason string) time.Duration {
	switch reason {
	case multicavaxv1alpha1.ReasonPending,
		multicavaxv1alpha1.ReasonMulticaOperatorMissing,
		multicavaxv1alpha1.ReasonTokenUnavailable,
		multicavaxv1alpha1.ReasonTokenUnresolved,
		multicavaxv1alpha1.ReasonWorkerNamespaceMissing,
		multicavaxv1alpha1.ReasonAgentUnavailable,
		multicavaxv1alpha1.ReasonAgentUnresolved:
		return registrationPoll
	}
	return secretResync
}

// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridges,verbs=get;list;watch;update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridges/finalizers,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridges/status,verbs=patch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridgeclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridgeclasses/status,verbs=patch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxprofiles,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxprofiles/status,verbs=patch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxmodelendpoints,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxmodelendpoints/status,verbs=patch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxagentcredentials,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxagentcredentials/status,verbs=patch
// +kubebuilder:rbac:groups=multica-operator.dev,resources=multicatokens;multicaservers;multicaserviceaccounts;multicaagents,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-operator.dev,resources=multicaruntimes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;create;update;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;create;update;delete
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;delete
// The operator holds workerpod.SecretVerbs because RBAC only lets it grant
// verbs it holds.
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;update;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// The credential provider's Deployment lives in a configurable namespace, so
// the Role that restarts it is hand-maintained in the chart's rbac.yaml.

// Reconcile leaves a running worker alone on input errors; a revocation
// deletes it.
func (r *MulticaAXBridgeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var br multicavaxv1alpha1.MulticaAXBridge
	if err := r.Get(ctx, req.NamespacedName, &br); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if br.DeletionTimestamp != nil {
		return r.finalize(ctx, &br)
	}
	observed := br.Status.DeepCopy()
	br.Status.Runtimes = validRuntimes(br.Status.Runtimes)

	in, err := r.render(ctx, &br)
	var dep *appsv1.Deployment
	if err == nil {
		dep, err = r.ensureWorker(ctx, &br, in)
	}
	if cerr, ok := errors.AsType[*conditionError](err); ok && cerr.Revoke {
		if cerr.Reason == multicavaxv1alpha1.ReasonNoProfiles {
			if err := r.pruneUnprofiled(ctx, &br, in.Adopted); err != nil {
				return ctrl.Result{}, err
			}
		}
		return r.revoke(ctx, &br, observed, cerr)
	}
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		if err := r.setReady(ctx, &br, observed, metav1.ConditionFalse, cerr.Reason, cerr.Message); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueAfter(cerr.Reason)}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	br.Status.WorkspaceID = in.Secrets.WorkspaceID
	br.Status.WorkerDeployment = &multicavaxv1alpha1.NamespacedObjectReference{Namespace: dep.Namespace, Name: dep.Name}
	br.Status.WorkerSPIFFEID = in.Placement.spiffeID()
	replicas := ptr.Deref(dep.Spec.Replicas, 1)
	status, reason := metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending
	msg := fmt.Sprintf("worker Deployment %s: %d/%d replicas ready", dep.Name, dep.Status.ReadyReplicas, replicas)
	res := ctrl.Result{RequeueAfter: secretResync}
	ready := dep.Status.ReadyReplicas > 0
	err = r.syncRuntimes(ctx, &br, in, ready)
	cerr, failed := errors.AsType[*conditionError](err)
	switch {
	case err != nil && !failed:
		return ctrl.Result{}, err
	case failed:
		reason, msg = cerr.Reason, msg+"; "+cerr.Message
		res.RequeueAfter = registrationPoll
	case replicas == 0:
		msg = fmt.Sprintf("worker Deployment %s is scaled to 0", dep.Name)
	case !ready:
		msg += r.workerCrashLoop(ctx, dep)
	case servedRuntimes(&br, in.Adopted) < len(in.Render.Runtimes):
		msg = fmt.Sprintf("worker Deployment %s is ready; waiting for the worker to register its runtimes (%d of %d known)",
			dep.Name, servedRuntimes(&br, in.Adopted), len(in.Render.Runtimes))
		res.RequeueAfter = registrationPoll
	default:
		status, reason = metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady
		msg = fmt.Sprintf("worker Deployment %s is ready and its %d runtime(s) are registered", dep.Name, len(br.Status.Runtimes))
	}
	if len(in.Adopted.Waiting) > 0 {
		msg += "; agent credentials waiting for their agent: " + strings.Join(in.Adopted.Waiting, ", ")
		res.RequeueAfter = registrationPoll
	}
	if len(in.Adopted.Conflicts) > 0 {
		msg += "; agent credentials left out because older ones cover the same agent: " + strings.Join(in.Adopted.Conflicts, ", ")
	}
	if len(in.Adopted.NotAllowed) > 0 {
		msg += "; agent credentials left out because a Secret they reference does not allow this namespace: " + strings.Join(in.Adopted.NotAllowed, ", ")
	}
	if len(in.Adopted.Rejected) > 0 {
		msg += "; MulticaAXProfiles left out because they are not Accepted (their MulticaRuntimes are kept): " + rejectedList(in.Adopted.Rejected)
	}
	if err := r.ensureNamespacePolicy(ctx, bridgeAtespace(&br, br.Status.WorkspaceID), in.CredentialNamespace); err != nil {
		status, reason, msg = metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable, msg+"; "+err.Error()
		res.RequeueAfter = registrationPoll
	}
	err = r.ensureRuntimeIDsConfigMap(ctx, &br)
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		status, reason, msg = metav1.ConditionFalse, cerr.Reason, msg+"; "+cerr.Message
	} else if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.setReady(ctx, &br, observed, status, reason, msg); err != nil {
		return ctrl.Result{}, err
	}
	return res, nil
}

// syncRuntimes learns runtime IDs from MulticaRuntimes when managed, else
// from the Multica API with the worker's own token, since only a runtime's
// owner may change its visibility.
func (r *MulticaAXBridgeReconciler) syncRuntimes(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, in *bridgeInputs, ready bool) error {
	if br.Spec.Managed != nil {
		sync, err := r.ensureMulticaRuntimes(ctx, br, in)
		if err != nil && !isConditionError(err) {
			return err
		}
		setRuntimes(br, sync, in)
		return err
	}
	if !ready {
		return nil
	}
	api := r.NewRuntimeAPI(in.Conn.ServerURL, string(in.Secrets.Token))
	registered, err := api.OwnRuntimes(ctx, br.Status.WorkspaceID)
	if err != nil {
		return conditionErrorf(multicavaxv1alpha1.ReasonRemoteError, "listing the runtimes failed: %v", err)
	}
	want := wireVisibility(br.Spec.Visibility)
	var found []multicavaxv1alpha1.BridgeRuntime
	processed := map[runtimeKey]bool{}
	for _, n := range in.Render.Runtimes {
		processed[runtimeKey{n.Profile, n.Harness}] = true
		i := slices.IndexFunc(registered, func(x RegisteredRuntime) bool { return x.DaemonID == n.DaemonID && x.Provider == n.Provider })
		if i < 0 {
			continue
		}
		if registered[i].Visibility != want {
			if err := api.SetVisibility(ctx, br.Status.WorkspaceID, registered[i].ID, want); err != nil {
				return conditionErrorf(multicavaxv1alpha1.ReasonRemoteError, "setting the visibility of runtime %s failed: %v", registered[i].ID, err)
			}
		}
		found = append(found, n.bridgeRuntime(registered[i].ID))
	}
	setRuntimes(br, runtimeSync{Found: found, Processed: processed, Kept: rejectedRuntimes(br, in.Adopted)}, in)
	return nil
}

// A standalone bridge keeps the status.runtimes of non-Accepted profiles.
func rejectedRuntimes(br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult) map[runtimeKey]bool {
	kept := map[runtimeKey]bool{}
	for _, rt := range br.Status.Runtimes {
		if _, ok := adopted.Rejected[rt.Profile]; ok {
			kept[statusKey(rt)] = true
		}
	}
	return kept
}

// setRuntimes also keeps entries of served runtimes an error left
// unprocessed.
func setRuntimes(br *multicavaxv1alpha1.MulticaAXBridge, sync runtimeSync, in *bridgeInputs) {
	served := map[runtimeKey]bool{}
	for _, n := range in.Render.Runtimes {
		served[runtimeKey{n.Profile, n.Harness}] = true
	}
	found := sync.Found
	for _, rt := range validRuntimes(br.Status.Runtimes) {
		key := statusKey(rt)
		if served[key] && !sync.Processed[key] || !served[key] && (sync.Kept == nil || sync.Kept[key]) {
			found = append(found, rt)
		}
	}
	slices.SortFunc(found, func(a, b multicavaxv1alpha1.BridgeRuntime) int {
		return cmp.Or(cmp.Compare(a.Profile, b.Profile), cmp.Compare(a.Harness, b.Harness))
	})
	br.Status.Runtimes = found
}

func validRuntimes(runtimes []multicavaxv1alpha1.BridgeRuntime) []multicavaxv1alpha1.BridgeRuntime {
	return slices.DeleteFunc(slices.Clone(runtimes), func(rt multicavaxv1alpha1.BridgeRuntime) bool {
		_, ok := wireHarness[rt.Harness]
		return !ok
	})
}

func statusKey(rt multicavaxv1alpha1.BridgeRuntime) runtimeKey {
	return runtimeKey{rt.Profile, wireHarness[rt.Harness]}
}

func servedRuntimes(br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult) int {
	n := 0
	for _, rt := range br.Status.Runtimes {
		if _, ok := adopted.Profiles[rt.Profile]; ok {
			n++
		}
	}
	return n
}

func wireVisibility(v multicavaxv1alpha1.Visibility) string {
	return strings.ToLower(runtimeVisibility(v))
}

// runtimeVisibility is the MulticaRuntime spelling.
func runtimeVisibility(v multicavaxv1alpha1.Visibility) string {
	if v == multicavaxv1alpha1.VisibilityPrivate {
		return "Private"
	}
	return "Public"
}

// ensureNamespacePolicy restarts the credential provider after a policy
// change, since it reads its policy only at startup.
func (r *MulticaAXBridgeReconciler) ensureNamespacePolicy(ctx context.Context, atespace, namespace string) error {
	allowed, err := r.NamespacePolicy.Allowed(ctx, atespace)
	if err != nil && !errors.Is(err, kube.ErrNotFound) {
		return fmt.Errorf("read the credential provider's namespace policy: %w", err)
	}
	if !slices.Contains(allowed, namespace) {
		if r.PolicyReadOnly {
			return fmt.Errorf("the credential provider's namespace policy does not grant atespace %q namespace %q; add {atespace: %s, allowedNamespaces: [%s]} and restart the provider",
				atespace, namespace, atespace, namespace)
		}
		if err := r.NamespacePolicy.EnsureAllowed(ctx, atespace, namespace); err != nil {
			return fmt.Errorf("grant atespace %q namespace %q in the credential provider's namespace policy: %w", atespace, namespace, err)
		}
		r.providerRestartPending.Store(true)
	}
	if !r.providerRestartPending.Load() {
		return nil
	}
	p := r.CredentialProvider
	if err := r.ProviderRestarter.RestartDeployment(ctx, p.Namespace, p.Name); err != nil {
		return fmt.Errorf("namespace policy granted, but restarting the credential provider failed: %w", err)
	}
	r.providerRestartPending.Store(false)
	ctrl.LoggerFrom(ctx).Info("credential provider restarted for its namespace policy", "deployment", p.String())
	return nil
}

func (r *MulticaAXBridgeReconciler) ensureRuntimeIDsConfigMap(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) error {
	spec := br.Spec.RuntimeIDsConfigMap
	if spec == nil || len(br.Status.Runtimes) == 0 {
		return nil
	}
	template := ptr.Deref(spec.Template, multicavaxv1alpha1.ObjectMetaTemplate{})
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: br.Namespace}}
	conflict := func() error {
		return conditionErrorf(multicavaxv1alpha1.ReasonConfigMapConflict,
			"spec.runtimeIDsConfigMap: ConfigMap %q exists and is not owned by this MulticaAXBridge", spec.Name)
	}
	return r.ensureOwned(ctx, br, cm, conflict, func() {
		cm.Annotations = maps.Clone(template.Annotations)
		cm.Labels = maps.Clone(template.Labels)
		cm.Data = make(map[string]string, len(br.Status.Runtimes))
		for _, rt := range br.Status.Runtimes {
			cm.Data[rt.Profile+"."+wireHarness[rt.Harness]] = rt.RuntimeID
		}
	})
}

type bridgeInputs struct {
	Class *multicavaxv1alpha1.MulticaAXBridgeClass
	admission
	Conn    *connection
	Render  *workerRender
	Adopted *adoptResult
	Secrets *resolvedSecrets
}

func bridgeClass(ctx context.Context, c client.Reader, br *multicavaxv1alpha1.MulticaAXBridge) (*multicavaxv1alpha1.MulticaAXBridgeClass, error) {
	var class multicavaxv1alpha1.MulticaAXBridgeClass
	err := c.Get(ctx, client.ObjectKey{Name: br.Spec.BridgeClassName}, &class)
	if apierrors.IsNotFound(err) {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonClassUnavailable,
			"spec.bridgeClassName: MulticaAXBridgeClass %q not found", br.Spec.BridgeClassName)
	}
	if err != nil {
		return nil, fmt.Errorf("get MulticaAXBridgeClass %q: %w", br.Spec.BridgeClassName, err)
	}
	return &class, nil
}

// render changes nothing. A ReasonNoProfiles error comes with inputs holding
// only Class, admission and Adopted.
func (r *MulticaAXBridgeReconciler) render(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*bridgeInputs, error) {
	class, err := bridgeClass(ctx, r.Client, br)
	if err != nil {
		return nil, err
	}
	adm, err := admitBridge(ctx, r.Client, class, br, r.WatchNamespace)
	if err != nil {
		return nil, err
	}
	adopted, err := r.adopt(ctx, br, adm.CredentialNamespace)
	if err != nil {
		return nil, err
	}
	// A missing Secret or endpoint may be about to be recreated (GitOps), so
	// the worker is left as it is rather than drained or re-rendered.
	if len(adopted.Missing) > 0 {
		reason := multicavaxv1alpha1.ReasonEndpointUnavailable
		if slices.Contains(slices.Collect(maps.Values(adopted.Rejected)), multicavaxv1alpha1.ReasonSecretUnavailable) {
			reason = multicavaxv1alpha1.ReasonSecretUnavailable
		}
		return nil, conditionErrorf(reason,
			"%s; the worker is left unchanged until the missing objects exist or the references are removed", strings.Join(adopted.Missing, "; "))
	}
	if len(adopted.Profiles) == 0 {
		return &bridgeInputs{Class: class, admission: adm, Adopted: adopted}, noProfiles(adopted)
	}
	conn, err := r.connection(ctx, br)
	if err != nil {
		return nil, err
	}
	secrets, err := r.resolveSecrets(ctx, class, br, conn)
	if err != nil {
		return nil, err
	}
	// The worker refuses the URL too, but checking here keeps the controller
	// from sending the token to it.
	if err := config.CheckServerURL(conn.ServerURL); err != nil {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%s: %v", conn.ServerURLField, err)
	}
	// The worker allows loopback for local development, but a pod cannot
	// reach the operator host's loopback.
	if u, _ := url.Parse(conn.ServerURL); loopback.Host(u.Hostname()) {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"%s: %q is a loopback address; the bridge runs in a pod and needs a server URL it can reach (a hostname with https)", conn.ServerURLField, conn.ServerURL)
	}
	render, err := renderWorker(renderInputs{
		Class:         class,
		Bridge:        br,
		Conn:          conn,
		Admission:     adm,
		WorkspaceID:   secrets.WorkspaceID,
		Adopted:       adopted,
		SecretsDigest: secrets.Digest,
	}, imageDefaults{Bridge: r.BridgeImage, Task: r.DefaultTaskImage})
	if err != nil {
		return nil, &conditionError{Reason: multicavaxv1alpha1.ReasonInvalidSpec, Message: err.Error()}
	}
	return &bridgeInputs{Class: class, admission: adm, Conn: conn, Render: render, Adopted: adopted, Secrets: secrets}, nil
}

// connection relies on the API server enforcing exactly one of standalone and
// managed.
func (r *MulticaAXBridgeReconciler) connection(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*connection, error) {
	if br.Spec.Standalone != nil {
		return standaloneConnection(br.Spec.Standalone), nil
	}
	return r.managedConnection(ctx, br)
}

type resolvedSecrets struct {
	// Digest hashes the referenced Secrets' resourceVersions, which change
	// with their values without the hash revealing them.
	Digest      string
	Token       []byte
	WorkspaceID string
	// Values are by env var name, copied for a remote worker.
	Values map[string][]byte
}

// resolveSecrets rejects an agent server key that resolves to the Multica
// token or is too short to derive tokens from.
func (r *MulticaAXBridgeReconciler) resolveSecrets(ctx context.Context, class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, conn *connection) (*resolvedSecrets, error) {
	h := sha256.New()
	get := func(field, name, key string) (*corev1.Secret, []byte, error) {
		if name == "" {
			return nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%s.name is required", field)
		}
		var secret corev1.Secret
		err := r.Get(ctx, client.ObjectKey{Namespace: br.Namespace, Name: name}, &secret)
		if apierrors.IsNotFound(err) {
			return nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonSecretUnavailable, "%s: Secret %q not found in namespace %q", field, name, br.Namespace)
		}
		if err != nil {
			return nil, nil, fmt.Errorf("get Secret %q: %w", name, err)
		}
		value, ok := secret.Data[key]
		if !ok {
			return nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonSecretUnavailable, "%s: Secret %q has no key %q", field, name, key)
		}
		writeField(h, field, secret.ResourceVersion)
		return &secret, value, nil
	}
	values := map[string][]byte{}
	var workspaceID string
	for _, s := range secretRefs(class, br, conn) {
		secret, value, err := get(s.field, s.ref.Name, s.key())
		if err != nil {
			return nil, err
		}
		values[s.env] = value
		if s.env == tokenEnvName {
			if workspaceID, err = resolveWorkspaceID(br, conn, s, secret); err != nil {
				return nil, err
			}
		}
	}
	if bytes.Equal(bytes.TrimSpace(values[tokenEnvName]), bytes.TrimSpace(values[serverKeyEnvName])) {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"spec.agentServerKeySecretRef resolves to the same value as %s; the agent server key must be a separate secret", conn.TokenField)
	}
	if len(bytes.TrimSpace(values[serverKeyEnvName])) < config.MinAgentServerKeyLen {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"spec.agentServerKeySecretRef must resolve to at least %d bytes; generate one with `openssl rand -hex 32`", config.MinAgentServerKeyLen)
	}
	return &resolvedSecrets{Digest: hex.EncodeToString(h.Sum(nil)), Token: values[tokenEnvName], WorkspaceID: workspaceID, Values: values}, nil
}

// resolveWorkspaceID must match a recorded status.workspaceID, which keys the
// runtimes' identity.
func resolveWorkspaceID(br *multicavaxv1alpha1.MulticaAXBridge, conn *connection, token secretRef, secret *corev1.Secret) (string, error) {
	id := conn.WorkspaceID
	if id == "" {
		id = string(secret.Data[multicavaxv1alpha1.WorkspaceIDSecretKey])
	}
	switch {
	case id == "":
		return "", conditionErrorf(multicavaxv1alpha1.ReasonSecretUnavailable,
			"no workspace ID: %s: Secret %q has no key %q", token.field, token.ref.Name, multicavaxv1alpha1.WorkspaceIDSecretKey)
	case br.Status.WorkspaceID != "" && id != br.Status.WorkspaceID:
		return "", conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"workspace ID changed from %q to %q; it keys the runtimes' identity, so create a new MulticaAXBridge instead", br.Status.WorkspaceID, id)
	}
	return id, nil
}

func (r *MulticaAXBridgeReconciler) adopt(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, credNS string) (*adoptResult, error) {
	profiles, err := listProfiles(ctx, r.Client, br.Namespace, profileBridgeIndex, br.Name)
	if err != nil {
		return nil, err
	}
	adopted := &adoptResult{
		Profiles:  map[string]config.Profile{},
		Endpoints: map[string]config.ModelEndpoint{},
		Bindings:  map[string]config.Binding{},
		Rejected:  map[string]string{},
	}
	for i := range profiles {
		p := &profiles[i]
		endpoints, _, err := acceptProfile(ctx, r.Client, r.APIReader, p, credNS)
		if cerr, ok := errors.AsType[*conditionError](err); ok {
			adopted.Rejected[p.Name] = cerr.Reason
			switch cerr.Reason {
			case multicavaxv1alpha1.ReasonSecretUnavailable, multicavaxv1alpha1.ReasonEndpointUnavailable:
				adopted.Missing = append(adopted.Missing, fmt.Sprintf("MulticaAXProfile %s: %s", p.Name, cerr.Message))
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		adopted.Profiles[p.Name] = configProfileFromCR(p)
		for name, e := range endpoints {
			adopted.Endpoints[name] = configEndpointFromCR(e)
		}
	}

	var list multicavaxv1alpha1.MulticaAXAgentCredentialsList
	if err := r.List(ctx, &list, client.InNamespace(br.Namespace)); err != nil {
		return nil, fmt.Errorf("list agent credentials: %w", err)
	}
	resolved, err := resolveCredentials(ctx, r.Client, list.Items)
	if err != nil {
		return nil, err
	}
	for _, rc := range resolved {
		switch {
		case rc.Err != nil:
			adopted.Waiting = append(adopted.Waiting, rc.Credentials.Name)
			continue
		case rc.ConflictsWith != "":
			adopted.Conflicts = append(adopted.Conflicts, rc.Credentials.Name)
			continue
		}
		err := secretsAllowed(ctx, r.APIReader, credNS, br.Namespace, credentialsSecrets(rc.Credentials, rc.AgentID, credNS))
		switch {
		case isConditionError(err):
			adopted.NotAllowed = append(adopted.NotAllowed, rc.Credentials.Name)
		case err != nil:
			return nil, err
		default:
			adopted.Bindings[rc.AgentID] = configBindingFromCR(rc.Credentials)
		}
	}
	return adopted, nil
}

func rejectedList(rejected map[string]string) string {
	parts := make([]string, 0, len(rejected))
	for _, name := range slices.Sorted(maps.Keys(rejected)) {
		parts = append(parts, fmt.Sprintf("%s (%s)", name, rejected[name]))
	}
	return strings.Join(parts, ", ")
}

// noProfiles revokes a bridge no Accepted profile names: a worker without
// runtimes must not keep running.
func noProfiles(adopted *adoptResult) error {
	msg := "no Accepted MulticaAXProfile names this bridge in spec.bridgeRef"
	if len(adopted.Rejected) > 0 {
		msg += "; not Accepted: " + rejectedList(adopted.Rejected)
	}
	return &conditionError{Reason: multicavaxv1alpha1.ReasonNoProfiles, Message: msg, Revoke: true}
}

func (r *MulticaAXBridgeReconciler) pruneUnprofiled(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, adopted *adoptResult) error {
	kept := rejectedRuntimes(br, adopted)
	if br.Spec.Managed != nil {
		existing, err := r.listMulticaRuntimes(ctx, br)
		if err != nil {
			return err
		}
		if kept, err = r.pruneMulticaRuntimes(ctx, br, adopted, existing, nil); err != nil {
			return err
		}
	}
	br.Status.Runtimes = slices.DeleteFunc(br.Status.Runtimes, func(rt multicavaxv1alpha1.BridgeRuntime) bool {
		return !kept[statusKey(rt)]
	})
	return nil
}

func managedBy(obj client.Object, br *multicavaxv1alpha1.MulticaAXBridge) bool {
	if metav1.IsControlledBy(obj, br) {
		return true
	}
	labels := obj.GetLabels()
	// A same-named bridge in another namespace stamps the same labels, so remote
	// objects must also name br's namespace.
	if obj.GetNamespace() != br.Namespace && (metav1.GetControllerOf(obj) != nil || labels[bridgeNamespaceLabel] != br.Namespace) {
		return false
	}
	for k, v := range managedLabels(br.Name) {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func otherBridge(obj client.Object, br *multicavaxv1alpha1.MulticaAXBridge) (namespace, name string) {
	labels := obj.GetLabels()
	namespace, name = labels[bridgeNamespaceLabel], labels[bridgeLabel]
	if ref := metav1.GetControllerOf(obj); ref != nil && ref.Kind == "MulticaAXBridge" {
		namespace, name = obj.GetNamespace(), ref.Name
	}
	if namespace == "" && obj.GetNamespace() == br.Namespace {
		namespace = br.Namespace
	}
	if namespace == "" || name == "" || namespace == br.Namespace && name == br.Name {
		return "", ""
	}
	return namespace, name
}

// workerConflict only logs an owner in another namespace, since br's tenant
// sees the condition.
func workerConflict(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, kind string, obj client.Object) func() error {
	return func() error {
		switch ns, name := otherBridge(obj, br); {
		case ns == br.Namespace:
			return conditionErrorf(multicavaxv1alpha1.ReasonWorkerConflict,
				"%s %s/%s belongs to MulticaAXBridge %s/%s; the two bridges' objects have the same name, so rename one of them",
				kind, obj.GetNamespace(), obj.GetName(), ns, name)
		case ns != "":
			ctrl.LoggerFrom(ctx).Info("a worker object belongs to another MulticaAXBridge",
				"kind", kind, "object", client.ObjectKeyFromObject(obj).String(), "owner", ns+"/"+name)
			return conditionErrorf(multicavaxv1alpha1.ReasonWorkerConflict,
				"%s %s/%s belongs to another MulticaAXBridge; the two bridges' objects have the same name",
				kind, obj.GetNamespace(), obj.GetName())
		}
		return conditionErrorf(multicavaxv1alpha1.ReasonWorkerConflict,
			"%s %s/%s exists and is not managed by this MulticaAXBridge; if it is the bridge's and lost its labels, re-add %s",
			kind, obj.GetNamespace(), obj.GetName(), klabels.Set(ownedLabels(br, obj.GetNamespace())))
	}
}

// ensureOwned leaves an existing object that is not br's alone and reports it
// as conflict.
func (r *MulticaAXBridgeReconciler) ensureOwned(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, obj client.Object, conflict func() error, mutate func()) error {
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, obj, func() error {
		if obj.GetResourceVersion() != "" && !managedBy(obj, br) {
			return conflict()
		}
		mutate()
		labels := obj.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		maps.Copy(labels, ownedLabels(br, obj.GetNamespace()))
		obj.SetLabels(labels)
		if obj.GetNamespace() != br.Namespace {
			return nil
		}
		return controllerutil.SetControllerReference(br, obj, r.Scheme)
	})
	switch {
	case err == nil || isConditionError(err):
		return err
	case apierrors.IsAlreadyExists(err):
		// The manager caches only labeled objects of some kinds, so an
		// unlabeled one looks absent until the create fails.
		return conflict()
	}
	return fmt.Errorf("ensure %T %s/%s: %w", obj, obj.GetNamespace(), obj.GetName(), err)
}

// ensureWorker drains an old worker elsewhere first, so no two workers serve
// the same runtimes.
func (r *MulticaAXBridgeReconciler) ensureWorker(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, in *bridgeInputs) (*appsv1.Deployment, error) {
	p := in.Placement
	if (p.Remote || in.CredentialNamespace != br.Namespace) && controllerutil.AddFinalizer(br, workerFinalizer) {
		if err := r.Update(ctx, br); err != nil {
			return nil, fmt.Errorf("add the %s finalizer: %w", workerFinalizer, err)
		}
	}
	// Record the place before creating anything there, so finalize and later
	// moves find whatever this reconcile leaves behind.
	here, recorded := p.location(), recordedWorker(br)
	if recorded != nil && *recorded != here || recorded == nil && p.Remote {
		old, err := r.removeWorkers(ctx, br, &here, true)
		if err != nil {
			return nil, err
		}
		if old != nil {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonPending,
				"moving the worker to %s: waiting for the previous Deployment %s to terminate", here, old)
		}
	}
	if recorded == nil || *recorded != here {
		if err := r.patchStatusField(ctx, br, func(b *multicavaxv1alpha1.MulticaAXBridge) {
			b.Status.WorkerDeployment = &multicavaxv1alpha1.NamespacedObjectReference{Namespace: here.Namespace, Name: here.Name}
		}); err != nil {
			return nil, fmt.Errorf("record the worker in status.workerDeployment: %w", err)
		}
	} else if err := r.drained(ctx, br, here); err != nil {
		return nil, err
	}

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: p.configSecret(), Namespace: p.Namespace}}
	if err := r.ensureOwned(ctx, br, secret, workerConflict(ctx, br, "Secret", secret), func() {
		secret.Data = map[string][]byte{workerpod.ConfigFile: in.Render.ConfigJSON}
	}); err != nil {
		return nil, err
	}
	if p.Remote {
		values := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace}}
		if err := r.ensureOwned(ctx, br, values, workerConflict(ctx, br, "Secret", values), func() {
			values.Data = maps.Clone(in.Secrets.Values)
		}); err != nil {
			return nil, err
		}
	}

	if err := r.ensureIdentity(ctx, br, in.admission); err != nil {
		return nil, err
	}
	if err := r.ensureJournalClaim(ctx, br, in); err != nil {
		return nil, err
	}
	if !p.Remote && !keepsRemoteObjects(br) {
		if err := r.removeFinalizer(ctx, br); err != nil {
			return nil, err
		}
	}

	want := desiredDeployment(in.Class, br, p, in.Render)
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
	err := r.ensureOwned(ctx, br, dep, workerConflict(ctx, br, "Deployment", dep), func() {
		if dep.ResourceVersion == "" {
			dep.Spec.Selector = want.Spec.Selector
			// Replicas are set on create only so a user scale to 0 sticks.
			dep.Spec.Replicas = want.Spec.Replicas
		} else if dep.Spec.Replicas != nil && *dep.Spec.Replicas > *want.Spec.Replicas {
			// A second worker could never take the journal lock.
			dep.Spec.Replicas = want.Spec.Replicas
		}
		// The API server defaults fields of the stored pod template, so the
		// template is compared through its hash annotation, which covers the
		// whole desired template, rather than field by field.
		if dep.Spec.Strategy.Type != want.Spec.Strategy.Type ||
			dep.Spec.Template.Annotations[templateHashAnnotation] != want.Spec.Template.Annotations[templateHashAnnotation] {
			dep.Spec.Strategy = want.Spec.Strategy
			dep.Spec.Template = want.Spec.Template
		}
	})
	if err != nil {
		return nil, err
	}
	return dep, nil
}

// ensureIdentity names objects in another credential namespace after the
// runtime's namespace: they cannot be owned and are shared by runtimes of
// every namespace.
// The credential namespace is recorded before anything is created there, and
// the previous one cleaned up first, so finalize finds the Role and
// RoleBinding without the class.
func (r *MulticaAXBridgeReconciler) ensureIdentity(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, adm admission) error {
	credNS, p := adm.CredentialNamespace, adm.Placement
	if old := br.Status.CredentialNamespace; old != credNS {
		if err := r.deleteCredentialRBAC(ctx, br, old); err != nil {
			return err
		}
		if err := r.patchStatusField(ctx, br, func(b *multicavaxv1alpha1.MulticaAXBridge) { b.Status.CredentialNamespace = credNS }); err != nil {
			return fmt.Errorf("record status.credentialNamespace: %w", err)
		}
	}
	roleName := credentialRoleName(br, credNS)
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace}}
	if err := r.ensureOwned(ctx, br, sa, workerConflict(ctx, br, "ServiceAccount", sa), func() {}); err != nil {
		return err
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: roleName, Namespace: credNS}}
	if err := r.ensureOwned(ctx, br, role, workerConflict(ctx, br, "Role", role), func() {
		role.Rules = []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: workerpod.SecretVerbs}}
	}); err != nil {
		return err
	}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: roleName, Namespace: credNS}}
	return r.ensureOwned(ctx, br, binding, workerConflict(ctx, br, "RoleBinding", binding), func() {
		binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: roleName}
		binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: p.Name, Namespace: p.Namespace}}
	})
}

// ensureJournalClaim records the claim before creating it and deletes the
// previously recorded one, like ensureIdentity. It keeps the claim's spec as
// created: most of it is immutable.
func (r *MulticaAXBridgeReconciler) ensureJournalClaim(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, in *bridgeInputs) error {
	want := desiredJournalClaim(in.Class, br, in.Placement)
	var ref *multicavaxv1alpha1.NamespacedObjectReference
	if want != nil {
		ref = &multicavaxv1alpha1.NamespacedObjectReference{Namespace: want.Namespace, Name: want.Name}
	}
	if old := br.Status.JournalClaim; !ptr.Equal(old, ref) {
		if old != nil {
			if err := r.deleteJournalClaim(ctx, br, types.NamespacedName{Namespace: old.Namespace, Name: old.Name}); err != nil {
				return err
			}
		}
		if err := r.patchStatusField(ctx, br, func(b *multicavaxv1alpha1.MulticaAXBridge) { b.Status.JournalClaim = ref }); err != nil {
			return fmt.Errorf("record status.journalClaim: %w", err)
		}
	}
	if want == nil {
		return nil
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
	err := r.Get(ctx, client.ObjectKeyFromObject(pvc), pvc)
	switch {
	case err == nil && pvc.DeletionTimestamp != nil && managedBy(pvc, br):
		return conditionErrorf(multicavaxv1alpha1.ReasonPending, "waiting for the previous PersistentVolumeClaim %s/%s to terminate", pvc.Namespace, pvc.Name)
	case client.IgnoreNotFound(err) != nil:
		return fmt.Errorf("get PersistentVolumeClaim %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	return r.ensureOwned(ctx, br, pvc, workerConflict(ctx, br, "PersistentVolumeClaim", pvc), func() {
		if pvc.ResourceVersion == "" {
			pvc.Spec = want.Spec
		}
	})
}

func (r *MulticaAXBridgeReconciler) deleteCredentialRBAC(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, namespace string) error {
	if namespace == "" {
		return nil
	}
	key := types.NamespacedName{Namespace: namespace, Name: credentialRoleName(br, namespace)}
	for _, obj := range []client.Object{&rbacv1.RoleBinding{}, &rbacv1.Role{}} {
		err := r.APIReader.Get(ctx, key, obj)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("get %T %s: %w", obj, key, err)
		}
		if err := r.deleteManaged(ctx, br, obj); err != nil {
			return err
		}
	}
	return nil
}

// keepsRemoteObjects reports objects in another namespace that outlive a
// revoked worker: the credential Role and RoleBinding and the journal claim.
func keepsRemoteObjects(br *multicavaxv1alpha1.MulticaAXBridge) bool {
	ns := br.Status.CredentialNamespace
	claim := br.Status.JournalClaim
	return ns != "" && ns != br.Namespace || claim != nil && claim.Namespace != br.Namespace
}

// setReady skips writing a status unchanged from observed.
func (r *MulticaAXBridgeReconciler) setReady(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, observed *multicavaxv1alpha1.MulticaAXBridgeStatus, status metav1.ConditionStatus, reason, message string) error {
	setCondition(&br.Status.Conditions, br.Generation, multicavaxv1alpha1.ConditionReady, status, reason, message)
	br.Status.ObservedGeneration = br.Generation
	base := br.DeepCopy()
	base.Status = *observed
	return updateStatus(ctx, r.Client, base, br)
}

var namespacePredicate = predicate.LabelChangedPredicate{}

// SetupWithManager requires IndexFields. MulticaRuntimes are watched only if
// their CRD is installed at startup; otherwise managed bridges poll them.
func (r *MulticaAXBridgeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXBridge{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&appsv1.Deployment{}, handler.EnqueueRequestsFromMapFunc(remoteBridge)).
		Watches(&corev1.ServiceAccount{}, handler.EnqueueRequestsFromMapFunc(remoteBridge)).
		WatchesMetadata(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.namespaceBridges), builder.WithPredicates(namespacePredicate)).
		Watches(&multicavaxv1alpha1.MulticaAXBridgeClass{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			return requestsOf(listBridges(ctx, r.Client, "", obj.GetName()))
		})).
		Watches(&multicavaxv1alpha1.MulticaAXProfile{}, handler.EnqueueRequestsFromMapFunc(bridgeOfProfile)).
		Watches(&multicavaxv1alpha1.MulticaAXModelEndpoint{}, handler.EnqueueRequestsFromMapFunc(r.bridgesOfEndpoint)).
		Watches(&multicavaxv1alpha1.MulticaAXAgentCredentials{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			return requestsOf(listBridges(ctx, r.Client, obj.GetNamespace()))
		}))
	_, err := mgr.GetRESTMapper().RESTMapping(multicaRuntimeGVK.GroupKind(), multicaRuntimeGVK.Version)
	switch {
	case err == nil:
		b = b.Owns(newUnstructured(multicaRuntimeGVK))
	case meta.IsNoMatchError(err):
		mgr.GetLogger().Info("the multica-operator.dev MulticaRuntime CRD is not installed; restart the operator after installing it to watch MulticaRuntimes")
	default:
		return fmt.Errorf("look up the MulticaRuntime CRD: %w", err)
	}
	return b.Named("multicaaxbridge").Complete(r)
}

// bridgeOfProfile maps old and new objects, so retargeting enqueues both.
func bridgeOfProfile(_ context.Context, obj client.Object) []reconcile.Request {
	p := obj.(*multicavaxv1alpha1.MulticaAXProfile)
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: p.Namespace, Name: p.Spec.BridgeRef.Name}}}
}

func (r *MulticaAXBridgeReconciler) bridgesOfEndpoint(ctx context.Context, obj client.Object) []reconcile.Request {
	profiles, err := listProfiles(ctx, r.Client, obj.GetNamespace(), profileEndpointIndex, obj.GetName())
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXProfiles for watch mapping")
		return nil
	}
	var requests []reconcile.Request
	for i := range profiles {
		for _, req := range bridgeOfProfile(ctx, &profiles[i]) {
			if !slices.Contains(requests, req) {
				requests = append(requests, req)
			}
		}
	}
	return requests
}

func listBridges(ctx context.Context, c client.Reader, namespace string, classes ...string) []multicavaxv1alpha1.MulticaAXBridge {
	var list multicavaxv1alpha1.MulticaAXBridgeList
	if err := c.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXBridges for watch mapping")
		return nil
	}
	if len(classes) == 0 {
		return list.Items
	}
	return slices.DeleteFunc(list.Items, func(br multicavaxv1alpha1.MulticaAXBridge) bool {
		return !slices.Contains(classes, br.Spec.BridgeClassName)
	})
}

// patchStatusField persists one status change via a copy, because a Patch
// response would overwrite br's other in-memory status computed this reconcile.
func (r *MulticaAXBridgeReconciler) patchStatusField(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, mutate func(*multicavaxv1alpha1.MulticaAXBridge)) error {
	patched := br.DeepCopy()
	mutate(patched)
	if err := r.Status().Patch(ctx, patched, client.MergeFrom(br)); err != nil {
		return err
	}
	mutate(br)
	br.ResourceVersion = patched.ResourceVersion
	return nil
}

// workerCrashLoop describes a restart-looping worker container, so the
// condition says why without a trip to the pod logs. Pods are not in the
// manager's cache, so they are listed uncached.
func (r *MulticaAXBridgeReconciler) workerCrashLoop(ctx context.Context, dep *appsv1.Deployment) string {
	if dep.Spec.Selector == nil {
		return ""
	}
	var pods corev1.PodList
	if err := r.APIReader.List(ctx, &pods, client.InNamespace(dep.Namespace), client.MatchingLabels(dep.Spec.Selector.MatchLabels)); err != nil {
		ctrl.LoggerFrom(ctx).V(1).Info("listing worker pods for crash-loop status failed", "error", err.Error())
		return ""
	}
	for i := range pods.Items {
		if pods.Items[i].DeletionTimestamp != nil {
			continue
		}
		for _, cs := range pods.Items[i].Status.ContainerStatuses {
			if cs.Name != workerContainer || (cs.Started != nil && *cs.Started) || cs.RestartCount == 0 {
				continue
			}
			term := cs.LastTerminationState.Terminated
			if term == nil || term.ExitCode == 0 {
				continue
			}
			out := fmt.Sprintf("; worker container restart-looping (exit %d)", term.ExitCode)
			if m := lastLine(term.Message, 300); m != "" {
				out += ": " + m
			}
			return out
		}
	}
	return ""
}

// lastLine returns the last non-empty line of s, cut to its last limit bytes.
// A slog JSON line renders as "msg" or "msg: error", without the timestamp, so
// the status does not change on every restart.
func lastLine(s string, limit int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	l := strings.TrimSpace(lines[len(lines)-1])
	var rec map[string]any
	if json.Unmarshal([]byte(l), &rec) == nil {
		if msg, ok := rec["msg"].(string); ok {
			l = msg
			if e, ok := rec["error"].(string); ok && e != "" {
				l += ": " + e
			}
		}
	}
	if len(l) > limit {
		l = "..." + strings.ToValidUTF8(l[len(l)-limit:], "")
	}
	return l
}
