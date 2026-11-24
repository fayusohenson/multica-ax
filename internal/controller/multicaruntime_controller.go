package controller

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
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
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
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

// MulticaRuntimeReconciler renders one worker Deployment and config Secret
// per MulticaRuntime.
type MulticaRuntimeReconciler struct {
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

func (r *MulticaRuntimeReconciler) defaults() imageDefaults {
	return imageDefaults{Bridge: r.BridgeImage, Task: r.DefaultTaskImage}
}

// registrationPoll is how often a ready worker's registration, and an
// unresolved agentIDFrom, are checked again.
const registrationPoll = 10 * time.Second

// secretResync is how often a runtime is re-rendered otherwise. Secrets are
// read uncached and not watched, so this is how changes to referenced Secrets,
// and a deleted config Secret, are picked up.
const secretResync = time.Minute

// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaruntimes,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaruntimes/status,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaruntimeclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaruntimeclasses/status,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaprofiles,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaprofiles/status,verbs=update
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaagentbindings,verbs=get;list;watch
// +kubebuilder:rbac:groups=multica-ax.dev,resources=multicaagentbindings/status,verbs=update
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;create;update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update
// The worker Role grants secrets delete, and RBAC only lets the operator
// grant verbs it holds.
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;update;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update
// The credential provider's Deployment lives in a configurable namespace, so
// the Role that restarts it is hand-maintained in the chart's rbac.yaml.

// Reconcile drives the worker toward the MulticaRuntime's desired state.
// Input errors update the Ready condition without modifying a running worker.
func (r *MulticaRuntimeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rt multicavaxv1alpha1.MulticaRuntime
	if err := r.Get(ctx, req.NamespacedName, &rt); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := rt.Status.DeepCopy()

	class, render, adopted, secrets, err := r.render(ctx, &rt)
	var dep *appsv1.Deployment
	if err == nil {
		dep, err = r.ensureWorker(ctx, class, &rt, render)
	}
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		return ctrl.Result{RequeueAfter: secretResync}, r.setReady(ctx, &rt, observed, metav1.ConditionFalse, cerr.Reason, cerr.Message)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	rt.Status.WorkspaceID = secrets.WorkspaceID
	rt.Status.WorkerDeployment = &corev1.LocalObjectReference{Name: dep.Name}
	replicas := ptr.Deref(dep.Spec.Replicas, 1)
	status, reason := metav1.ConditionFalse, multicavaxv1alpha1.ReasonPending
	msg := fmt.Sprintf("worker Deployment %s: %d/%d replicas ready", dep.Name, dep.Status.ReadyReplicas, replicas)
	res := ctrl.Result{RequeueAfter: secretResync}
	if dep.Status.ReadyReplicas > 0 {
		registered, err := r.syncRuntime(ctx, &rt, secrets)
		switch {
		case err != nil:
			reason, msg = multicavaxv1alpha1.ReasonRemoteError, fmt.Sprintf("worker Deployment %s is ready, but syncing its runtime failed: %v", dep.Name, err)
			res.RequeueAfter = registrationPoll
		case !registered:
			msg = fmt.Sprintf("worker Deployment %s is ready; waiting for the worker to register its runtime", dep.Name)
			res.RequeueAfter = registrationPoll
		default:
			status, reason = metav1.ConditionTrue, multicavaxv1alpha1.ReasonReady
			msg = fmt.Sprintf("worker Deployment %s is ready and runtime %s is registered", dep.Name, rt.Status.RuntimeID)
		}
	}
	if len(adopted.Waiting) > 0 {
		msg += "; bindings waiting for their agent: " + strings.Join(adopted.Waiting, ", ")
		res.RequeueAfter = registrationPoll
	}
	if len(adopted.Conflicts) > 0 {
		msg += "; bindings left out because an older binding binds the same agent: " + strings.Join(adopted.Conflicts, ", ")
	}
	if err := r.ensureNamespacePolicy(ctx, runtimeAtespace(&rt), credentialNamespace(class, &rt)); err != nil {
		status, reason, msg = metav1.ConditionFalse, multicavaxv1alpha1.ReasonPolicyUnavailable, msg+"; "+err.Error()
		res.RequeueAfter = registrationPoll
	}
	err = r.ensureRuntimeIDConfigMap(ctx, &rt)
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		status, reason, msg = metav1.ConditionFalse, cerr.Reason, msg+"; "+cerr.Message
	} else if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.setReady(ctx, &rt, observed, status, reason, msg); err != nil {
		return ctrl.Result{}, err
	}
	return res, nil
}

// syncRuntime records the runtime the worker registered and applies
// spec.visibility to it. Only the runtime's owner may change its visibility,
// so this uses the worker's own token. It reports whether the runtime is
// registered.
func (r *MulticaRuntimeReconciler) syncRuntime(ctx context.Context, rt *multicavaxv1alpha1.MulticaRuntime, secrets *resolvedSecrets) (bool, error) {
	if r.NewRuntimeAPI == nil {
		return rt.Status.RuntimeID != "", nil
	}
	api := r.NewRuntimeAPI(rt.Spec.ServerURL, string(secrets.Token))
	runtimes, err := api.OwnRuntimes(ctx, rt.Status.WorkspaceID)
	if err != nil {
		return false, err
	}
	bridge := rt.Spec.BridgeName
	if bridge == "" {
		bridge = config.DefaultBridgeName
	}
	daemonID := multicaclient.DaemonID(rt.Status.WorkspaceID, bridge)
	i := slices.IndexFunc(runtimes, func(x RegisteredRuntime) bool { return x.DaemonID == daemonID })
	if i < 0 {
		return false, nil
	}
	rt.Status.RuntimeID = runtimes[i].ID
	want := wireVisibility(rt.Spec.Visibility)
	if runtimes[i].Visibility == want {
		return true, nil
	}
	if err := api.SetVisibility(ctx, rt.Status.WorkspaceID, runtimes[i].ID, want); err != nil {
		return false, err
	}
	return true, nil
}

// wireVisibility maps spec.visibility onto the Multica API's values.
func wireVisibility(v multicavaxv1alpha1.Visibility) string {
	if v == multicavaxv1alpha1.VisibilityPrivate {
		return "private"
	}
	return "public"
}

// ensureNamespacePolicy lets atespace's tasks read credentials from namespace
// and restarts the credential provider, which reads its policy only at
// startup, once after the policy changes. With PolicyReadOnly it only checks.
func (r *MulticaRuntimeReconciler) ensureNamespacePolicy(ctx context.Context, atespace, namespace string) error {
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

// ensureRuntimeIDConfigMap publishes status.runtimeID in the ConfigMap
// spec.runtimeIDConfigMap names, once the runtime ID is known.
func (r *MulticaRuntimeReconciler) ensureRuntimeIDConfigMap(ctx context.Context, rt *multicavaxv1alpha1.MulticaRuntime) error {
	spec := rt.Spec.RuntimeIDConfigMap
	if spec == nil || rt.Status.RuntimeID == "" {
		return nil
	}
	template := ptr.Deref(spec.Template, multicavaxv1alpha1.ObjectMetaTemplate{})
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: rt.Namespace}}
	conflict := conditionErrorf(multicavaxv1alpha1.ReasonConfigMapConflict,
		"spec.runtimeIDConfigMap: ConfigMap %q exists and is not owned by this MulticaRuntime", spec.Name)
	return r.ensureOwned(ctx, rt, cm, conflict, func() {
		cm.Annotations = maps.Clone(template.Annotations)
		cm.Labels = maps.Clone(template.Labels)
		cm.Data = map[string]string{multicavaxv1alpha1.RuntimeIDConfigMapKey: rt.Status.RuntimeID}
	})
}

func (r *MulticaRuntimeReconciler) render(ctx context.Context, rt *multicavaxv1alpha1.MulticaRuntime) (*multicavaxv1alpha1.MulticaRuntimeClass, *workerRender, *adoptResult, *resolvedSecrets, error) {
	var class multicavaxv1alpha1.MulticaRuntimeClass
	err := r.Get(ctx, client.ObjectKey{Name: rt.Spec.RuntimeClassName}, &class)
	if apierrors.IsNotFound(err) {
		return nil, nil, nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonClassUnavailable,
			"spec.runtimeClassName: MulticaRuntimeClass %q not found", rt.Spec.RuntimeClassName)
	}
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("get MulticaRuntimeClass %q: %w", rt.Spec.RuntimeClassName, err)
	}
	secrets, err := r.resolveSecrets(ctx, &class, rt)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	adopted, err := r.adopt(ctx, rt)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	// The worker refuses the URL too, but checking here keeps the controller
	// from sending the token to it.
	if err := config.CheckServerURL(rt.Spec.ServerURL); err != nil {
		return nil, nil, nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "spec.serverURL: %v", err)
	}
	// The workspace ID is recorded only once the worker is ensured.
	withID := rt.DeepCopy()
	withID.Status.WorkspaceID = secrets.WorkspaceID
	render, err := renderWorker(&class, withID, adopted, r.defaults(), secrets.Digest)
	if err != nil {
		return nil, nil, nil, nil, &conditionError{Reason: multicavaxv1alpha1.ReasonInvalidSpec, Message: err.Error()}
	}
	return &class, render, adopted, secrets, nil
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
func (r *MulticaRuntimeReconciler) resolveSecrets(ctx context.Context, class *multicavaxv1alpha1.MulticaRuntimeClass, rt *multicavaxv1alpha1.MulticaRuntime) (*resolvedSecrets, error) {
	h := sha256.New()
	get := func(field, name, key string) (*corev1.Secret, []byte, error) {
		if name == "" {
			return nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%s.name is required", field)
		}
		var secret corev1.Secret
		err := r.Get(ctx, client.ObjectKey{Namespace: rt.Namespace, Name: name}, &secret)
		if apierrors.IsNotFound(err) {
			return nil, nil, conditionErrorf(multicavaxv1alpha1.ReasonSecretUnavailable, "%s: Secret %q not found in namespace %q", field, name, rt.Namespace)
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
	for _, s := range secretRefs(class, rt) {
		secret, value, err := get(s.field, s.ref.Name, s.key())
		if err != nil {
			return nil, err
		}
		values[s.env] = value
		if s.env == tokenEnvName {
			if workspaceID, err = resolveWorkspaceID(rt, s, secret); err != nil {
				return nil, err
			}
		}
	}
	if subtle.ConstantTimeCompare(values[tokenEnvName], values[serverPasswordEnvName]) == 1 {
		return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"spec.agentServerPasswordSecretRef resolves to the same value as spec.tokenSecretRef; the agent server password is exposed to the sandbox and must be a separate secret")
	}
	return &resolvedSecrets{Digest: hex.EncodeToString(h.Sum(nil)), Token: values[tokenEnvName], WorkspaceID: workspaceID}, nil
}

// resolveWorkspaceID returns spec.workspaceID, or else the token Secret's
// workspaceID key. It must match a recorded status.workspaceID: that keys the
// worker's runtime identity.
func resolveWorkspaceID(rt *multicavaxv1alpha1.MulticaRuntime, token secretRef, secret *corev1.Secret) (string, error) {
	id := rt.Spec.WorkspaceID
	if id == "" {
		id = string(secret.Data[multicavaxv1alpha1.WorkspaceIDSecretKey])
	}
	switch {
	case id == "":
		return "", conditionErrorf(multicavaxv1alpha1.ReasonSecretUnavailable,
			"spec.workspaceID is unset and %s: Secret %q has no key %q", token.field, token.ref.Name, multicavaxv1alpha1.WorkspaceIDSecretKey)
	case rt.Status.WorkspaceID != "" && id != rt.Status.WorkspaceID:
		return "", conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec,
			"workspace ID changed from %q to %q; it keys the runtime's identity, so create a new MulticaRuntime instead", rt.Status.WorkspaceID, id)
	}
	return id, nil
}

// adopt resolves the bindings and profiles the runtime adopts (see the
// adoption rules in adoption.go). A missing profile blocks the render; a
// binding whose agent is not resolvable yet, or that loses an agent
// conflict, is left out and reported.
func (r *MulticaRuntimeReconciler) adopt(ctx context.Context, rt *multicavaxv1alpha1.MulticaRuntime) (*adoptResult, error) {
	var bindings []*multicavaxv1alpha1.MulticaAgentBinding
	if sel := rt.Spec.AgentBindingSelector; sel != nil {
		if _, err := metav1.LabelSelectorAsSelector(sel); err != nil {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "spec.agentBindingSelector is invalid: %v", err)
		}
		var list multicavaxv1alpha1.MulticaAgentBindingList
		if err := r.List(ctx, &list, client.InNamespace(rt.Namespace)); err != nil {
			return nil, fmt.Errorf("list agent bindings: %w", err)
		}
		bindings = adoptedBindings(rt, list.Items)
	}

	profileSources := adoptedProfiles(rt, bindings)
	defaultProfile, err := defaultProfileName(rt, profileSources)
	if err != nil {
		return nil, err
	}
	adopted := &adoptResult{
		Profiles:       make(map[string]config.Profile, len(profileSources)),
		Bindings:       make(map[string]config.Binding, len(bindings)),
		DefaultProfile: defaultProfile,
	}
	for _, name := range slices.Sorted(maps.Keys(profileSources)) {
		var p multicavaxv1alpha1.MulticaProfile
		err := r.Get(ctx, client.ObjectKey{Namespace: rt.Namespace, Name: name}, &p)
		if apierrors.IsNotFound(err) {
			return nil, conditionErrorf(multicavaxv1alpha1.ReasonProfileUnavailable,
				"%s names MulticaProfile %q, which does not exist in namespace %q", profileSources[name], name, rt.Namespace)
		}
		if err != nil {
			return nil, fmt.Errorf("get profile %q: %w", name, err)
		}
		adopted.Profiles[name] = configProfileFromCR(&p)
	}

	resolved, err := resolveBindings(ctx, r.Client, bindings)
	if err != nil {
		return nil, err
	}
	for _, rb := range resolved {
		switch {
		case rb.Err != nil:
			adopted.Waiting = append(adopted.Waiting, rb.Binding.Name)
		case rb.ConflictsWith != "":
			adopted.Conflicts = append(adopted.Conflicts, rb.Binding.Name)
		default:
			adopted.Bindings[rb.AgentID] = configBindingFromCR(rb.Binding)
		}
	}
	return adopted, nil
}

// managedBy reports whether obj is rt's: controlled by it, or, for the
// unowned objects in another namespace, carrying the labels it stamps.
func managedBy(obj client.Object, rt *multicavaxv1alpha1.MulticaRuntime) bool {
	if metav1.IsControlledBy(obj, rt) {
		return true
	}
	for k, v := range managedLabels(rt.Name) {
		if obj.GetLabels()[k] != v {
			return false
		}
	}
	return true
}

// workerConflict reports an object the worker needs that exists but is not
// the runtime's.
func workerConflict(kind string, obj client.Object) error {
	return conditionErrorf(multicavaxv1alpha1.ReasonWorkerConflict,
		"%s %s/%s exists and is not managed by this MulticaRuntime; if it is the runtime's and lost its app.kubernetes.io/managed-by label, re-add it",
		kind, obj.GetNamespace(), obj.GetName())
}

// ensureOwned creates or updates obj through mutate, then stamps rt's labels
// and, in rt's namespace, its controller reference. An existing object that
// is not rt's is left alone and reported as conflict.
func (r *MulticaRuntimeReconciler) ensureOwned(ctx context.Context, rt *multicavaxv1alpha1.MulticaRuntime, obj client.Object, conflict error, mutate func()) error {
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, obj, func() error {
		if obj.GetResourceVersion() != "" && !managedBy(obj, rt) {
			return conflict
		}
		mutate()
		labels := obj.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		maps.Copy(labels, managedLabels(rt.Name))
		obj.SetLabels(labels)
		if obj.GetNamespace() != rt.Namespace {
			return nil
		}
		return controllerutil.SetControllerReference(rt, obj, r.Scheme)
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
func (r *MulticaRuntimeReconciler) ensureWorker(ctx context.Context, class *multicavaxv1alpha1.MulticaRuntimeClass, rt *multicavaxv1alpha1.MulticaRuntime, render *workerRender) (*appsv1.Deployment, error) {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: configSecretName(rt.Name), Namespace: rt.Namespace}}
	if err := r.ensureOwned(ctx, rt, secret, workerConflict("Secret", secret), func() {
		secret.Data = map[string][]byte{configFileName: render.ConfigJSON}
	}); err != nil {
		return nil, err
	}

	if err := r.ensureIdentity(ctx, class, rt); err != nil {
		return nil, err
	}

	want := desiredDeployment(class, rt, render)
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
	err := r.ensureOwned(ctx, rt, dep, workerConflict("Deployment", dep), func() {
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
func (r *MulticaRuntimeReconciler) ensureIdentity(ctx context.Context, class *multicavaxv1alpha1.MulticaRuntimeClass, rt *multicavaxv1alpha1.MulticaRuntime) error {
	name := workerName(rt.Name)
	credNS := credentialNamespace(class, rt)
	roleName := name
	if credNS != rt.Namespace {
		roleName = credentialRoleName(rt)
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rt.Namespace}}
	if err := r.ensureOwned(ctx, rt, sa, workerConflict("ServiceAccount", sa), func() {}); err != nil {
		return err
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: roleName, Namespace: credNS}}
	if err := r.ensureOwned(ctx, rt, role, workerConflict("Role", role), func() {
		role.Rules = []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "create", "update", "delete"}}}
	}); err != nil {
		return err
	}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: roleName, Namespace: credNS}}
	return r.ensureOwned(ctx, rt, binding, workerConflict("RoleBinding", binding), func() {
		binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: roleName}
		binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: rt.Namespace}}
	})
}

// setReady writes the Ready condition. observed is the status as read at the
// start of the reconcile; an unchanged status is not written.
func (r *MulticaRuntimeReconciler) setReady(ctx context.Context, rt *multicavaxv1alpha1.MulticaRuntime, observed *multicavaxv1alpha1.MulticaRuntimeStatus, status metav1.ConditionStatus, reason, message string) error {
	meta.SetStatusCondition(&rt.Status.Conditions, metav1.Condition{
		Type:               multicavaxv1alpha1.ConditionReady,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: rt.Generation,
	})
	rt.Status.ObservedGeneration = rt.Generation
	if apiequality.Semantic.DeepEqual(*observed, rt.Status) {
		return nil
	}
	if err := r.Status().Update(ctx, rt); err != nil {
		return fmt.Errorf("update MulticaRuntime status: %w", err)
	}
	return nil
}

// SetupWithManager registers the controller. Class, profile and binding
// changes enqueue the runtimes that depend on them; Secrets are resynced (see
// secretResync).
func (r *MulticaRuntimeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaRuntime{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&multicavaxv1alpha1.MulticaRuntimeClass{}, r.mapRuntimes(func(_ context.Context, obj client.Object) (string, runtimeMatcher) {
			return "", func(rt *multicavaxv1alpha1.MulticaRuntime) bool { return rt.Spec.RuntimeClassName == obj.GetName() }
		})).
		Watches(&multicavaxv1alpha1.MulticaProfile{}, r.mapRuntimes(r.profileMatcher)).
		Watches(&multicavaxv1alpha1.MulticaAgentBinding{}, r.mapRuntimes(func(_ context.Context, obj client.Object) (string, runtimeMatcher) {
			return obj.GetNamespace(), func(rt *multicavaxv1alpha1.MulticaRuntime) bool {
				return selectorMatches(rt.Spec.AgentBindingSelector, obj)
			}
		})).
		Named("multicaruntime").
		Complete(r)
}

type runtimeMatcher func(*multicavaxv1alpha1.MulticaRuntime) bool

// matcherFor returns the namespace to search ("" for all) and the runtimes
// an object's change affects.
type matcherFor func(context.Context, client.Object) (string, runtimeMatcher)

func (r *MulticaRuntimeReconciler) mapRuntimes(matcher matcherFor) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		namespace, match := matcher(ctx, obj)
		return r.requestsFor(ctx, namespace, match)
	})
}

// requestsFor returns the runtimes in namespace ("" for all) for which match
// is true.
func (r *MulticaRuntimeReconciler) requestsFor(ctx context.Context, namespace string, match runtimeMatcher) []reconcile.Request {
	var list multicavaxv1alpha1.MulticaRuntimeList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaRuntimes for watch mapping")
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

// profileMatcher matches the runtimes that adopt a profile. A missing
// profile matches by name, so creating it unblocks the runtime.
func (r *MulticaRuntimeReconciler) profileMatcher(ctx context.Context, profile client.Object) (string, runtimeMatcher) {
	var list multicavaxv1alpha1.MulticaAgentBindingList
	if err := r.List(ctx, &list, client.InNamespace(profile.GetNamespace())); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaAgentBindings for watch mapping")
	}
	return profile.GetNamespace(), func(rt *multicavaxv1alpha1.MulticaRuntime) bool {
		return runtimeAdoptsProfile(rt, list.Items, profile.GetName())
	}
}

func runtimeAdoptsProfile(rt *multicavaxv1alpha1.MulticaRuntime, bindings []multicavaxv1alpha1.MulticaAgentBinding, name string) bool {
	_, ok := adoptedProfiles(rt, adoptedBindings(rt, bindings))[name]
	return ok
}
