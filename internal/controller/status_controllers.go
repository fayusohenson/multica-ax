package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
)

// The reconcilers here only write status. They are separate from the
// MulticaAXBridge reconciler so that one writer computes each status from
// every bridge in the namespace, instead of bridges racing to merge theirs.

func setCondition(conditions *[]metav1.Condition, generation int64, conditionType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(conditions, metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
	})
}

// updateStatus patches obj's status against orig, taken before obj was
// mutated. Each status has one writer, so the patch carries no resourceVersion
// and cannot conflict. It writes nothing when the status is unchanged.
func updateStatus(ctx context.Context, c client.Client, orig, obj client.Object) error {
	patch := client.MergeFrom(orig)
	data, err := patch.Data(obj)
	if err != nil {
		return fmt.Errorf("build %T status patch: %w", obj, err)
	}
	if string(data) == "{}" {
		return nil
	}
	if err := c.Status().Patch(ctx, obj, patch); err != nil {
		return fmt.Errorf("patch %T status: %w", obj, err)
	}
	return nil
}

func conditionFrom(err error, okReason, okMessage string) (metav1.ConditionStatus, string, string) {
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		return metav1.ConditionFalse, cerr.Reason, cerr.Message
	}
	if err != nil {
		return metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec, err.Error()
	}
	return metav1.ConditionTrue, okReason, okMessage
}

func mapNamespace(c client.Reader) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		var list multicavaxv1alpha1.MulticaAXAgentCredentialsList
		if err := c.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXAgentCredentials for watch mapping")
			return nil
		}
		return requestsOf(list.Items)
	})
}

// MulticaAXBridgeClassReconciler reports whether a class renders a config the
// worker's loader accepts.
type MulticaAXBridgeClassReconciler struct {
	client.Client
	BridgeImage      string
	DefaultTaskImage string
	// WatchNamespace is the manager's --watch-namespace; empty watches all.
	WatchNamespace string
}

// Reconcile sets the class's Accepted condition.
func (r *MulticaAXBridgeClassReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var class multicavaxv1alpha1.MulticaAXBridgeClass
	if err := r.Get(ctx, req.NamespacedName, &class); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	orig := class.DeepCopy()
	err := validateClass(&class, imageDefaults{Bridge: r.BridgeImage, Task: r.DefaultTaskImage}, r.WatchNamespace)
	status, reason, msg := conditionFrom(err, multicavaxv1alpha1.ReasonAccepted, "the class renders a valid worker config")
	setCondition(&class.Status.Conditions, class.Generation, multicavaxv1alpha1.ConditionAccepted, status, reason, msg)
	class.Status.ObservedGeneration = class.Generation
	return ctrl.Result{}, updateStatus(ctx, r.Client, orig, &class)
}

// SetupWithManager registers the controller.
func (r *MulticaAXBridgeClassReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXBridgeClass{}).
		Named("multicaaxbridgeclass").
		Complete(r)
}

// bridgeServing returns br's credential namespace, or a *conditionError when
// it may not run a worker.
func bridgeServing(ctx context.Context, c client.Reader, br *multicavaxv1alpha1.MulticaAXBridge, watchNamespace string) (string, error) {
	if br.DeletionTimestamp != nil {
		return "", conditionErrorf(multicavaxv1alpha1.ReasonBridgeUnavailable, "MulticaAXBridge %q is being deleted", br.Name)
	}
	class, err := bridgeClass(ctx, c, br)
	var adm admission
	if err == nil {
		adm, err = admitBridge(ctx, c, class, br, watchNamespace)
	}
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		return "", conditionErrorf(cerr.Reason, "MulticaAXBridge %s: %s", br.Name, cerr.Message)
	}
	return adm.CredentialNamespace, err
}

// gitCredentialsResync polls default-named git Secrets, which are not watched.
const gitCredentialsResync = 10 * time.Minute

// MulticaAXProfileReconciler reports whether a profile's bridge accepts it.
type MulticaAXProfileReconciler struct {
	client.Client
	// APIReader reads credential Secrets uncached.
	APIReader client.Reader
	// WatchNamespace is the manager's --watch-namespace; empty watches all.
	WatchNamespace string
}

// Reconcile sets the profile's status. Referenced Secrets are not watched but
// resynced at secretResync.
func (r *MulticaAXProfileReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p multicavaxv1alpha1.MulticaAXProfile
	if err := r.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	orig := p.DeepCopy()
	p.Status.Bridge = p.Spec.BridgeRef.Name
	p.Status.Runtimes = nil
	gitReported := false

	var res ctrl.Result
	var br multicavaxv1alpha1.MulticaAXBridge
	err := r.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: p.Spec.BridgeRef.Name}, &br)
	switch {
	case apierrors.IsNotFound(err):
		err = conditionErrorf(multicavaxv1alpha1.ReasonBridgeUnavailable,
			"spec.bridgeRef: MulticaAXBridge %q not found in namespace %q", p.Spec.BridgeRef.Name, p.Namespace)
	case err != nil:
		return ctrl.Result{}, fmt.Errorf("get MulticaAXBridge %q: %w", p.Spec.BridgeRef.Name, err)
	default:
		var credNS string
		credNS, err = bridgeServing(ctx, r.Client, &br, r.WatchNamespace)
		if err != nil && !isConditionError(err) {
			return ctrl.Result{}, err
		}
		if err == nil && credNS != br.Namespace {
			res.RequeueAfter = secretResync
		}
		if err == nil {
			var cfg config.Config
			if _, cfg, err = acceptProfile(ctx, r.Client, r.APIReader, &p, credNS); err != nil && !isConditionError(err) {
				return ctrl.Result{}, err
			}
			if err == nil {
				gitStatus, gitReason, gitMsg, ok, gerr := gitCredentialsCondition(ctx, r.APIReader, cfg, p.Name)
				if gerr != nil {
					return ctrl.Result{}, gerr
				}
				// Default-named git Secrets are not watched, so poll slowly, even before one exists.
				if hasDefaultGitSecret(cfg, p.Name) && (res.RequeueAfter == 0 || res.RequeueAfter > gitCredentialsResync) {
					res.RequeueAfter = gitCredentialsResync
				}
				if ok {
					gitReported = true
					setCondition(&p.Status.Conditions, p.Generation, multicavaxv1alpha1.ConditionGitCredentials, gitStatus, gitReason, gitMsg)
				}
			}
		}
		for _, rt := range br.Status.Runtimes {
			if rt.Profile == p.Name {
				p.Status.Runtimes = append(p.Status.Runtimes, multicavaxv1alpha1.ProfileRuntime{Harness: rt.Harness, RuntimeID: rt.RuntimeID, Provider: rt.Provider})
			}
		}
	}
	if !gitReported {
		meta.RemoveStatusCondition(&p.Status.Conditions, multicavaxv1alpha1.ConditionGitCredentials)
	}
	msg := fmt.Sprintf("accepted by MulticaAXBridge %s; %d runtime(s) registered", br.Name, len(p.Status.Runtimes))
	status, reason, msg := conditionFrom(err, multicavaxv1alpha1.ReasonAccepted, msg)
	setCondition(&p.Status.Conditions, p.Generation, multicavaxv1alpha1.ConditionAccepted, status, reason, msg)
	p.Status.ObservedGeneration = p.Generation
	return res, updateStatus(ctx, r.Client, orig, &p)
}

// SetupWithManager requires IndexFields on the manager.
func (r *MulticaAXProfileReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXProfile{}).
		Watches(&multicavaxv1alpha1.MulticaAXBridge{}, r.profilesBy(profileBridgeIndex)).
		Watches(&multicavaxv1alpha1.MulticaAXModelEndpoint{}, r.profilesBy(profileEndpointIndex)).
		Watches(&multicavaxv1alpha1.MulticaAXBridgeClass{}, handler.EnqueueRequestsFromMapFunc(r.profilesOfClass)).
		WatchesMetadata(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.profilesInNamespace), builder.WithPredicates(namespacePredicate)).
		Named("multicaaxprofile").
		Complete(r)
}

func (r *MulticaAXProfileReconciler) profilesInNamespace(ctx context.Context, ns client.Object) []reconcile.Request {
	var list multicavaxv1alpha1.MulticaAXProfileList
	if err := r.List(ctx, &list, client.InNamespace(ns.GetName())); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXProfiles for watch mapping")
		return nil
	}
	return requestsOf(list.Items)
}

func (r *MulticaAXProfileReconciler) profilesOfClass(ctx context.Context, class client.Object) []reconcile.Request {
	var requests []reconcile.Request
	for _, br := range listBridges(ctx, r.Client, "", class.GetName()) {
		profiles, err := listProfiles(ctx, r.Client, br.Namespace, profileBridgeIndex, br.Name)
		if err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXProfiles for watch mapping")
			return nil
		}
		requests = append(requests, requestsOf(profiles)...)
	}
	return requests
}

func (r *MulticaAXProfileReconciler) profilesBy(field string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		profiles, err := listProfiles(ctx, r.Client, obj.GetNamespace(), field, obj.GetName())
		if err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXProfiles for watch mapping")
			return nil
		}
		return requestsOf(profiles)
	})
}

// MulticaAXModelEndpointReconciler reports whether an endpoint is valid and
// which profiles reference it.
type MulticaAXModelEndpointReconciler struct {
	client.Client
}

// Reconcile sets the Accepted condition and status.profiles.
func (r *MulticaAXModelEndpointReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var e multicavaxv1alpha1.MulticaAXModelEndpoint
	if err := r.Get(ctx, req.NamespacedName, &e); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	orig := e.DeepCopy()
	profiles, err := listProfiles(ctx, r.Client, e.Namespace, profileEndpointIndex, e.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	e.Status.Profiles = nil
	for _, p := range profiles {
		e.Status.Profiles = append(e.Status.Profiles, p.Name)
	}
	msg := fmt.Sprintf("valid; referenced by %d MulticaAXProfile(s)", len(profiles))
	status, reason, msg := conditionFrom(validateEndpoint(&e), multicavaxv1alpha1.ReasonAccepted, msg)
	setCondition(&e.Status.Conditions, e.Generation, multicavaxv1alpha1.ConditionAccepted, status, reason, msg)
	e.Status.ObservedGeneration = e.Generation
	return ctrl.Result{}, updateStatus(ctx, r.Client, orig, &e)
}

// SetupWithManager maps old and new profiles, so an endpoint a profile stops
// referencing is enqueued too.
func (r *MulticaAXModelEndpointReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXModelEndpoint{}).
		Watches(&multicavaxv1alpha1.MulticaAXProfile{}, handler.EnqueueRequestsFromMapFunc(endpointsOfProfile)).
		Named("multicaaxmodelendpoint").
		Complete(r)
}

func endpointsOfProfile(_ context.Context, obj client.Object) []reconcile.Request {
	p := obj.(*multicavaxv1alpha1.MulticaAXProfile)
	requests := make([]reconcile.Request, 0, len(p.Spec.ModelEndpoints))
	for _, ref := range p.Spec.ModelEndpoints {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: p.Namespace, Name: ref.Name}})
	}
	return requests
}

// MulticaAXAgentCredentialsReconciler reports agent credentials' resolved
// agent, their problems, and which bridges apply them.
type MulticaAXAgentCredentialsReconciler struct {
	client.Client
	// APIReader reads credential Secrets uncached.
	APIReader client.Reader
	// WatchNamespace is the manager's --watch-namespace; empty watches all.
	WatchNamespace string
}

// Reconcile sets the Ready condition, status.agentID and status.bridges.
func (r *MulticaAXAgentCredentialsReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cr multicavaxv1alpha1.MulticaAXAgentCredentials
	if err := r.Get(ctx, req.NamespacedName, &cr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	orig := cr.DeepCopy()

	var bridges multicavaxv1alpha1.MulticaAXBridgeList
	if err := r.List(ctx, &bridges, client.InNamespace(cr.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAXBridges: %w", err)
	}
	var all multicavaxv1alpha1.MulticaAXAgentCredentialsList
	if err := r.List(ctx, &all, client.InNamespace(cr.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAXAgentCredentials: %w", err)
	}
	resolved, err := resolveCredentials(ctx, r.Client, all.Items)
	if err != nil {
		return ctrl.Result{}, err
	}
	i := slices.IndexFunc(resolved, func(rc resolvedCredentials) bool { return rc.Credentials.Name == cr.Name })
	if i < 0 {
		// Not listed yet; the watch enqueues it again.
		return ctrl.Result{}, nil
	}
	own := resolved[i]
	cr.Status.AgentID = own.AgentID

	// agentIDFrom and agentRef sources and Secrets are not watched.
	res := ctrl.Result{RequeueAfter: secretResync}
	err = own.Err
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		res.RequeueAfter = requeueAfter(cerr.Reason)
	} else if own.ConflictsWith != "" {
		err = conditionErrorf(multicavaxv1alpha1.ReasonAgentConflict,
			"the older agent credentials %q cover agent %q; these are left out", own.ConflictsWith, own.AgentID)
	}
	cr.Status.Bridges = nil
	if err == nil {
		for i := range bridges.Items {
			br := &bridges.Items[i]
			// A bridge that may not run a worker applies nothing; its own
			// status says why.
			credNS, nsErr := bridgeServing(ctx, r.Client, br, r.WatchNamespace)
			switch {
			case isConditionError(nsErr):
				continue
			case nsErr != nil:
				return ctrl.Result{}, nsErr
			}
			allowed := secretsAllowed(ctx, r.APIReader, credNS, br.Namespace, credentialsSecrets(&cr, own.AgentID, credNS))
			switch {
			case isConditionError(allowed):
				err = cmp.Or(err, allowed)
				continue
			case allowed != nil:
				return ctrl.Result{}, allowed
			}
			cr.Status.Bridges = append(cr.Status.Bridges, br.Name)
		}
		slices.Sort(cr.Status.Bridges)
	}
	msg := fmt.Sprintf("agent %s; no MulticaAXBridge in the namespace", own.AgentID)
	if len(cr.Status.Bridges) > 0 {
		msg = fmt.Sprintf("agent %s; applied by %d MulticaAXBridge(s)", own.AgentID, len(cr.Status.Bridges))
	}
	status, reason, msg := conditionFrom(err, multicavaxv1alpha1.ReasonReady, msg)
	setCondition(&cr.Status.Conditions, cr.Generation, multicavaxv1alpha1.ConditionReady, status, reason, msg)
	cr.Status.ObservedGeneration = cr.Generation
	return res, updateStatus(ctx, r.Client, orig, &cr)
}

// SetupWithManager enqueues every credentials object in the namespace on a
// credentials or bridge change, since either can change another's conflict or
// bridges.
func (r *MulticaAXAgentCredentialsReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("multicaaxagentcredentials").
		Watches(&multicavaxv1alpha1.MulticaAXAgentCredentials{}, mapNamespace(r.Client)).
		Watches(&multicavaxv1alpha1.MulticaAXBridge{}, mapNamespace(r.Client)).
		Watches(&multicavaxv1alpha1.MulticaAXBridgeClass{}, handler.EnqueueRequestsFromMapFunc(r.credentialsOfClass)).
		Complete(r)
}

func (r *MulticaAXAgentCredentialsReconciler) credentialsOfClass(ctx context.Context, class client.Object) []reconcile.Request {
	var requests []reconcile.Request
	seen := map[string]bool{}
	for _, br := range listBridges(ctx, r.Client, "", class.GetName()) {
		if seen[br.Namespace] {
			continue
		}
		seen[br.Namespace] = true
		var list multicavaxv1alpha1.MulticaAXAgentCredentialsList
		if err := r.List(ctx, &list, client.InNamespace(br.Namespace)); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXAgentCredentials for watch mapping")
			return nil
		}
		requests = append(requests, requestsOf(list.Items)...)
	}
	return requests
}

func requestsOf[T any, PT interface {
	*T
	client.Object
}](items []T) []reconcile.Request {
	requests := make([]reconcile.Request, 0, len(items))
	for i := range items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(PT(&items[i]))})
	}
	return requests
}
