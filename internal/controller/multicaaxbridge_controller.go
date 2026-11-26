package controller

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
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
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

// conditionError is a user-fixable input error. The reconciler reports it on
// the Ready condition and leaves the existing worker untouched.
type conditionError struct {
	Reason  string
	Message string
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
	Scheme *runtime.Scheme

	// BridgeImage is the default worker image; a class's spec.bridge.image
	// overrides it.
	BridgeImage string
	// DefaultTaskImage is the default AX task image; a class's
	// spec.tasks.image overrides it.
	DefaultTaskImage string
	// NewRuntimeAPI returns a Multica client for a server URL and user token.
	NewRuntimeAPI func(serverURL, token string) RuntimeAPI

	// NamespacePolicy is the credential provider's policy; nil skips it.
	NamespacePolicy kube.NamespacePolicy
	// ProviderRestarter restarts CredentialProvider, the provider Deployment.
	ProviderRestarter  kube.DeploymentRestarter
	CredentialProvider types.NamespacedName
	// PolicyReadOnly only checks the grant, for a policy that Helm or GitOps owns.
	PolicyReadOnly bool
	// shortcut: in memory, so a restart that failed before the operator
	// restarted is not retried; persist it on the provider if that matters.
	providerRestartPending atomic.Bool
}

func (r *MulticaAXBridgeReconciler) defaults() imageDefaults {
	return imageDefaults{Bridge: r.BridgeImage, Task: r.DefaultTaskImage}
}

// registrationPoll is how often a ready worker's registration, unresolved
// agent credentials and missing multica-operator.dev objects are checked
// again.
const registrationPoll = 10 * time.Second

// secretResync is how often a bridge is re-rendered otherwise. Secrets are
// read uncached and not watched, so this is how changes to referenced Secrets,
// and a deleted config Secret, are picked up.
const secretResync = time.Minute

// waitingReasons are input errors another controller is expected to clear,
// so they are checked at registrationPoll.
var waitingReasons = []string{
	multicavaxv1alpha1.ReasonMulticaOperatorMissing,
	multicavaxv1alpha1.ReasonTokenUnavailable,
	multicavaxv1alpha1.ReasonTokenUnresolved,
}

// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridges,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridges/status,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridgeclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxbridgeclasses/status,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxprofiles,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxprofiles/status,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxagentcredentials,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaaxagentcredentials/status,verbs=update
// +kubebuilder:rbac:groups=multica-operator.dev,resources=multicatokens;multicaservers;multicaserviceaccounts;multicaagents,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-operator.dev,resources=multicaruntimes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;create;update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update
// The worker Role grants secrets delete, and RBAC only lets the operator
// grant verbs it holds.
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;update;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update
// The credential provider's Deployment lives in a configurable namespace, so
// the Role that restarts it is hand-maintained in the chart's rbac.yaml.

// Reconcile drives the worker toward the MulticaAXBridge's desired state.
// Input errors update the Ready condition without modifying a running worker.
func (r *MulticaAXBridgeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var br multicavaxv1alpha1.MulticaAXBridge
	if err := r.Get(ctx, req.NamespacedName, &br); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := br.Status.DeepCopy()

	in, err := r.render(ctx, &br)
	var dep *appsv1.Deployment
	if err == nil {
		dep, err = r.ensureWorker(ctx, in.Class, &br, in.Render)
	}
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		res := ctrl.Result{RequeueAfter: secretResync}
		if slices.Contains(waitingReasons, cerr.Reason) {
			res.RequeueAfter = registrationPoll
		}
		return res, r.setReady(ctx, &br, observed, metav1.ConditionFalse, cerr.Reason, cerr.Message)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	br.Status.WorkspaceID = in.Secrets.WorkspaceID
	br.Status.WorkerDeployment = &corev1.LocalObjectReference{Name: dep.Name}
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
	case !ready:
		// The replica count is the message.
	case len(br.Status.Runtimes) < len(in.Render.Runtimes):
		msg = fmt.Sprintf("worker Deployment %s is ready; waiting for the worker to register its runtimes (%d of %d known)",
			dep.Name, len(br.Status.Runtimes), len(in.Render.Runtimes))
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
	if err := r.ensureNamespacePolicy(ctx, bridgeAtespace(&br), credentialNamespace(in.Class, &br)); err != nil {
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

// syncRuntimes records the runtimes the worker registered in
// status.runtimes. A managed bridge declares a MulticaRuntime for each and
// learns the IDs from them. A standalone one, once its worker is ready, finds
// them through the Multica API and applies standalone.visibility; only a
// runtime's owner may change its visibility, so this uses the worker's own
// token. Remote errors are RemoteError condition errors.
func (r *MulticaAXBridgeReconciler) syncRuntimes(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, in *bridgeInputs, ready bool) error {
	if br.Spec.Managed != nil {
		found, err := r.ensureMulticaRuntimes(ctx, br, in.Conn, in.Render)
		if err != nil {
			return err
		}
		br.Status.Runtimes = found
		return nil
	}
	if !ready || r.NewRuntimeAPI == nil {
		return nil
	}
	api := r.NewRuntimeAPI(in.Conn.ServerURL, string(in.Secrets.Token))
	registered, err := api.OwnRuntimes(ctx, br.Status.WorkspaceID)
	if err != nil {
		return conditionErrorf(multicavaxv1alpha1.ReasonRemoteError, "listing the runtimes failed: %v", err)
	}
	want := wireVisibility(br.Spec.Standalone.Visibility)
	var found []multicavaxv1alpha1.BridgeRuntime
	for _, n := range in.Render.Runtimes {
		i := slices.IndexFunc(registered, func(x RegisteredRuntime) bool { return x.DaemonID == n.DaemonID && x.Provider == n.Provider })
		if i < 0 {
			continue
		}
		if registered[i].Visibility != want {
			if err := api.SetVisibility(ctx, br.Status.WorkspaceID, registered[i].ID, want); err != nil {
				return conditionErrorf(multicavaxv1alpha1.ReasonRemoteError, "setting the visibility of runtime %s failed: %v", registered[i].ID, err)
			}
		}
		found = append(found, multicavaxv1alpha1.BridgeRuntime{Profile: n.Profile, RuntimeID: registered[i].ID, Provider: n.Provider})
	}
	br.Status.Runtimes = found
	return nil
}

// wireVisibility maps standalone.visibility onto the Multica API's values.
func wireVisibility(v multicavaxv1alpha1.Visibility) string {
	if v == multicavaxv1alpha1.VisibilityPrivate {
		return "private"
	}
	return "public"
}

// ensureNamespacePolicy lets atespace's tasks read credentials from namespace
// and restarts the credential provider, which reads its policy only at
// startup, once after the policy changes. With PolicyReadOnly it only checks.
func (r *MulticaAXBridgeReconciler) ensureNamespacePolicy(ctx context.Context, atespace, namespace string) error {
	if r.NamespacePolicy == nil {
		return nil
	}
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

// ensureRuntimeIDsConfigMap publishes status.runtimes, keyed by profile, in
// the ConfigMap spec.runtimeIDsConfigMap names, once a runtime ID is known.
func (r *MulticaAXBridgeReconciler) ensureRuntimeIDsConfigMap(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) error {
	spec := br.Spec.RuntimeIDsConfigMap
	if spec == nil || len(br.Status.Runtimes) == 0 {
		return nil
	}
	template := ptr.Deref(spec.Template, multicavaxv1alpha1.ObjectMetaTemplate{})
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: br.Namespace}}
	conflict := conditionErrorf(multicavaxv1alpha1.ReasonConfigMapConflict,
		"spec.runtimeIDsConfigMap: ConfigMap %q exists and is not owned by this MulticaAXBridge", spec.Name)
	return r.ensureOwned(ctx, br, cm, conflict, func() {
		cm.Annotations = maps.Clone(template.Annotations)
		cm.Labels = maps.Clone(template.Labels)
		cm.Data = make(map[string]string, len(br.Status.Runtimes))
		for _, rt := range br.Status.Runtimes {
			cm.Data[rt.Profile] = rt.RuntimeID
		}
	})
}

// bridgeInputs is what render resolved for one reconcile.
type bridgeInputs struct {
	Class   *multicavaxv1alpha1.MulticaAXBridgeClass
	Conn    *connection
	Render  *workerRender
	Adopted *adoptResult
	Secrets *resolvedSecrets
}

func (r *MulticaAXBridgeReconciler) render(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*bridgeInputs, error) {
	var class multicavaxv1alpha1.MulticaAXBridgeClass
	err := r.Get(ctx, client.ObjectKey{Name: br.Spec.BridgeClassName}, &class)
	if apierrors.IsNotFound(err) {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonClassUnavailable,
			"spec.bridgeClassName: MulticaAXBridgeClass %q not found", br.Spec.BridgeClassName)
	}
	if err != nil {
		return nil, fmt.Errorf("get MulticaAXBridgeClass %q: %w", br.Spec.BridgeClassName, err)
	}
	conn, err := r.connection(ctx, br)
	if err != nil {
		return nil, err
	}
	secrets, err := r.resolveSecrets(ctx, &class, br, conn)
	if err != nil {
		return nil, err
	}
	adopted, err := r.adopt(ctx, br)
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
	if u, _ := url.Parse(conn.ServerURL); config.LoopbackHost(u.Hostname()) {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"%s: %q is a loopback address; the bridge runs in a pod and needs a server URL it can reach (a hostname with https)", conn.ServerURLField, conn.ServerURL)
	}
	// The workspace ID is recorded only once the worker is ensured.
	withID := br.DeepCopy()
	withID.Status.WorkspaceID = secrets.WorkspaceID
	render, err := renderWorker(&class, withID, conn, adopted, r.defaults(), secrets.Digest)
	if err != nil {
		return nil, &conditionError{Reason: multicavaxv1alpha1.ReasonInvalidSpec, Message: err.Error()}
	}
	return &bridgeInputs{Class: &class, Conn: conn, Render: render, Adopted: adopted, Secrets: secrets}, nil
}

// connection resolves the bridge's connection. The API server enforces
// exactly one of standalone and managed.
func (r *MulticaAXBridgeReconciler) connection(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*connection, error) {
	switch {
	case br.Spec.Standalone != nil:
		return standaloneConnection(br.Spec.Standalone), nil
	case br.Spec.Managed != nil:
		return r.managedConnection(ctx, br)
	}
	return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "one of spec.standalone and spec.managed is required")
}

// resolvedSecrets is what resolveSecrets read.
type resolvedSecrets struct {
	// Digest hashes the referenced Secrets' resourceVersions, which change
	// with their values without the hash revealing them.
	Digest      string
	Token       []byte
	WorkspaceID string
}

// resolveSecrets checks that every referenced Secret key exists. The agent
// server password is copied into every task's environment, so a reference
// resolving to the Multica token is rejected: that would hand the real token
// to the sandbox.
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
	if subtle.ConstantTimeCompare(values[tokenEnvName], values[serverPasswordEnvName]) == 1 {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"spec.agentServerPasswordSecretRef resolves to the same value as %s; the agent server password is exposed to the sandbox and must be a separate secret", conn.TokenField)
	}
	return &resolvedSecrets{Digest: hex.EncodeToString(h.Sum(nil)), Token: values[tokenEnvName], WorkspaceID: workspaceID}, nil
}

// resolveWorkspaceID returns standalone.workspaceID, or else the token
// Secret's workspaceID key. It must match a recorded status.workspaceID: that
// keys the runtimes' identity.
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

// adopt resolves the listed profiles and the agent credentials in the
// bridge's namespace (see adoption.go). A missing profile blocks the render;
// credentials whose agent is not resolvable yet, or that lose an agent
// conflict, are left out and reported.
func (r *MulticaAXBridgeReconciler) adopt(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (*adoptResult, error) {
	if len(br.Spec.Profiles) == 0 {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "spec.profiles must list at least one MulticaAXProfile")
	}
	adopted := &adoptResult{
		Profiles: make(map[string]config.Profile, len(br.Spec.Profiles)),
		Bindings: map[string]config.Binding{},
	}
	for _, ref := range br.Spec.Profiles {
		var p multicavaxv1alpha1.MulticaAXProfile
		err := r.Get(ctx, client.ObjectKey{Namespace: br.Namespace, Name: ref.Name}, &p)
		if apierrors.IsNotFound(err) {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonProfileUnavailable,
				"spec.profiles names MulticaAXProfile %q, which does not exist in namespace %q", ref.Name, br.Namespace)
		}
		if err != nil {
			return nil, fmt.Errorf("get profile %q: %w", ref.Name, err)
		}
		adopted.Profiles[ref.Name] = configProfileFromCR(&p)
	}

	var list multicavaxv1alpha1.MulticaAXAgentCredentialsList
	if err := r.List(ctx, &list, client.InNamespace(br.Namespace)); err != nil {
		return nil, fmt.Errorf("list agent credentials: %w", err)
	}
	resolved, err := resolveCredentials(ctx, r.Client, sortedCredentials(list.Items))
	if err != nil {
		return nil, err
	}
	for _, rc := range resolved {
		switch {
		case rc.Err != nil:
			adopted.Waiting = append(adopted.Waiting, rc.Credentials.Name)
		case rc.ConflictsWith != "":
			adopted.Conflicts = append(adopted.Conflicts, rc.Credentials.Name)
		default:
			adopted.Bindings[rc.AgentID] = configBindingFromCR(rc.Credentials)
		}
	}
	return adopted, nil
}

// managedBy reports whether obj is br's: controlled by it, or, for the
// unowned objects in another namespace, carrying the labels it stamps.
func managedBy(obj client.Object, br *multicavaxv1alpha1.MulticaAXBridge) bool {
	if metav1.IsControlledBy(obj, br) {
		return true
	}
	labels := obj.GetLabels()
	for k, v := range managedLabels(br.Name) {
		if labels[k] != v && (k != bridgeLabel || labels[legacyBridgeLabel] != v) {
			return false
		}
	}
	return true
}

// workerConflict reports an object the worker needs that exists but is not
// the bridge's.
func workerConflict(kind string, obj client.Object) error {
	return conditionErrorf(multicavaxv1alpha1.ReasonWorkerConflict,
		"%s %s/%s exists and is not managed by this MulticaAXBridge; if it is the bridge's and lost its app.kubernetes.io/managed-by label, re-add it",
		kind, obj.GetNamespace(), obj.GetName())
}

// ensureOwned creates or updates obj through mutate, then stamps br's labels
// and, in br's namespace, its controller reference. An existing object that
// is not br's is left alone and reported as conflict.
func (r *MulticaAXBridgeReconciler) ensureOwned(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, obj client.Object, conflict error, mutate func()) error {
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, obj, func() error {
		if obj.GetResourceVersion() != "" && !managedBy(obj, br) {
			return conflict
		}
		mutate()
		labels := obj.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		maps.Copy(labels, managedLabels(br.Name))
		delete(labels, legacyBridgeLabel)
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
		return conflict
	}
	return fmt.Errorf("ensure %T %s/%s: %w", obj, obj.GetNamespace(), obj.GetName(), err)
}

// ensureWorker creates or updates the config Secret and worker Deployment,
// both owned by the runtime. Unchanged renders write nothing.
func (r *MulticaAXBridgeReconciler) ensureWorker(ctx context.Context, class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, render *workerRender) (*appsv1.Deployment, error) {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: configSecretName(br.Name), Namespace: br.Namespace}}
	if err := r.ensureOwned(ctx, br, secret, workerConflict("Secret", secret), func() {
		secret.Data = map[string][]byte{configFileName: render.ConfigJSON}
	}); err != nil {
		return nil, err
	}

	if err := r.ensureIdentity(ctx, class, br); err != nil {
		return nil, err
	}

	want := desiredDeployment(class, br, render)
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
	err := r.ensureOwned(ctx, br, dep, workerConflict("Deployment", dep), func() {
		if dep.ResourceVersion == "" {
			dep.Spec.Selector = want.Spec.Selector
		}
		// The API server defaults fields of the stored pod template, so the
		// template is compared through its hash annotation, which covers the
		// whole desired template, rather than field by field.
		if ptr.Deref(dep.Spec.Replicas, 1) != ptr.Deref(want.Spec.Replicas, 1) ||
			dep.Spec.Strategy.Type != want.Spec.Strategy.Type ||
			dep.Spec.Template.Annotations[configHashAnnotation] != want.Spec.Template.Annotations[configHashAnnotation] {
			dep.Spec.Replicas = want.Spec.Replicas
			dep.Spec.Strategy = want.Spec.Strategy
			dep.Spec.Template = want.Spec.Template
		}
	})
	if err != nil {
		return nil, err
	}
	return dep, nil
}

// ensureIdentity creates the worker's ServiceAccount and its access to
// credential Secrets, which the worker writes for the egress gateway. Objects
// in another credential namespace cannot be owned and outlive the runtime;
// they are shared by runtimes of every namespace, so their names include the
// runtime's namespace.
func (r *MulticaAXBridgeReconciler) ensureIdentity(ctx context.Context, class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge) error {
	name := workerName(br.Name)
	credNS := credentialNamespace(class, br)
	roleName := name
	if credNS != br.Namespace {
		roleName = credentialRoleName(br)
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: br.Namespace}}
	if err := r.ensureOwned(ctx, br, sa, workerConflict("ServiceAccount", sa), func() {}); err != nil {
		return err
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: roleName, Namespace: credNS}}
	if err := r.ensureOwned(ctx, br, role, workerConflict("Role", role), func() {
		role.Rules = []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "create", "update", "delete"}}}
	}); err != nil {
		return err
	}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: roleName, Namespace: credNS}}
	return r.ensureOwned(ctx, br, binding, workerConflict("RoleBinding", binding), func() {
		binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: roleName}
		binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: br.Namespace}}
	})
}

// setReady writes the Ready condition. observed is the status as read at the
// start of the reconcile; an unchanged status is not written.
func (r *MulticaAXBridgeReconciler) setReady(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, observed *multicavaxv1alpha1.MulticaAXBridgeStatus, status metav1.ConditionStatus, reason, message string) error {
	meta.SetStatusCondition(&br.Status.Conditions, metav1.Condition{
		Type:               multicavaxv1alpha1.ConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: br.Generation,
	})
	br.Status.ObservedGeneration = br.Generation
	if apiequality.Semantic.DeepEqual(*observed, br.Status) {
		return nil
	}
	if err := r.Status().Update(ctx, br); err != nil {
		return fmt.Errorf("update MulticaAXBridge status: %w", err)
	}
	return nil
}

// SetupWithManager registers the controller. Class, profile and credentials
// changes enqueue the bridges that depend on them; Secrets are resynced (see
// secretResync). MulticaRuntimes are watched only if their CRD is installed
// when the manager starts; otherwise managed bridges poll them.
func (r *MulticaAXBridgeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXBridge{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&multicavaxv1alpha1.MulticaAXBridgeClass{}, r.mapBridges(func(obj client.Object) (string, bridgeMatcher) {
			return "", func(br *multicavaxv1alpha1.MulticaAXBridge) bool { return br.Spec.BridgeClassName == obj.GetName() }
		})).
		Watches(&multicavaxv1alpha1.MulticaAXProfile{}, r.mapBridges(func(obj client.Object) (string, bridgeMatcher) {
			return obj.GetNamespace(), func(br *multicavaxv1alpha1.MulticaAXBridge) bool { return listsProfile(br, obj.GetName()) }
		})).
		Watches(&multicavaxv1alpha1.MulticaAXAgentCredentials{}, r.mapBridges(func(obj client.Object) (string, bridgeMatcher) {
			return obj.GetNamespace(), func(*multicavaxv1alpha1.MulticaAXBridge) bool { return true }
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

type bridgeMatcher func(*multicavaxv1alpha1.MulticaAXBridge) bool

// matcherFor returns the namespace to search ("" for all) and the bridges an
// object's change affects.
type matcherFor func(client.Object) (string, bridgeMatcher)

func (r *MulticaAXBridgeReconciler) mapBridges(matcher matcherFor) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		namespace, match := matcher(obj)
		return r.requestsFor(ctx, namespace, match)
	})
}

// requestsFor returns the bridges in namespace ("" for all) for which match
// is true.
func (r *MulticaAXBridgeReconciler) requestsFor(ctx context.Context, namespace string, match bridgeMatcher) []reconcile.Request {
	var list multicavaxv1alpha1.MulticaAXBridgeList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXBridges for watch mapping")
		return nil
	}
	var requests []reconcile.Request
	for i := range list.Items {
		if match(&list.Items[i]) {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return requests
}
