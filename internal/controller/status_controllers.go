package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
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

// updateStatus writes obj's status unless it equals observed.
func updateStatus(ctx context.Context, c client.Client, obj client.Object, observed, current any) error {
	if apiequality.Semantic.DeepEqual(observed, current) {
		return nil
	}
	if err := c.Status().Update(ctx, obj); err != nil {
		return fmt.Errorf("update %T status: %w", obj, err)
	}
	return nil
}

// conditionFrom maps a validation result onto a condition status, reason
// and message.
func conditionFrom(err error, okReason, okMessage string) (metav1.ConditionStatus, string, string) {
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		return metav1.ConditionFalse, cerr.Reason, cerr.Message
	}
	if err != nil {
		return metav1.ConditionFalse, multicavaxv1alpha1.ReasonInvalidSpec, err.Error()
	}
	return metav1.ConditionTrue, okReason, okMessage
}

// mapNamespace maps an event to the agent credentials names returns, given
// the credentials in the event's namespace.
func mapNamespace(c client.Reader, names func(client.Object, []multicavaxv1alpha1.MulticaAXAgentCredentials) []string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		var list multicavaxv1alpha1.MulticaAXAgentCredentialsList
		if err := c.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXAgentCredentials for watch mapping")
			return nil
		}
		var requests []reconcile.Request
		for _, name := range names(obj, list.Items) {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: obj.GetNamespace(), Name: name}})
		}
		return requests
	})
}

// MulticaAXBridgeClassReconciler reports whether a class renders a config
// the worker's loader accepts.
type MulticaAXBridgeClassReconciler struct {
	client.Client
	BridgeImage      string
	DefaultTaskImage string
}

// Reconcile sets the class's Accepted condition.
func (r *MulticaAXBridgeClassReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var class multicavaxv1alpha1.MulticaAXBridgeClass
	if err := r.Get(ctx, req.NamespacedName, &class); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := class.Status.DeepCopy()
	status, reason, msg := conditionFrom(
		validateClass(&class, imageDefaults{Bridge: r.BridgeImage, Task: r.DefaultTaskImage}),
		multicavaxv1alpha1.ReasonAccepted, "the class renders a valid worker config")
	setCondition(&class.Status.Conditions, class.Generation, multicavaxv1alpha1.ConditionAccepted, status, reason, msg)
	class.Status.ObservedGeneration = class.Generation
	return ctrl.Result{}, updateStatus(ctx, r.Client, &class, *observed, class.Status)
}

// SetupWithManager registers the controller.
func (r *MulticaAXBridgeClassReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXBridgeClass{}).
		Named("multicaaxbridgeclass").
		Complete(r)
}

// MulticaAXProfileReconciler reports whether a profile is valid on its own
// and which bridges list it.
type MulticaAXProfileReconciler struct {
	client.Client
}

// Reconcile sets the profile's Ready condition and status.bridges.
func (r *MulticaAXProfileReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p multicavaxv1alpha1.MulticaAXProfile
	if err := r.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := p.Status.DeepCopy()

	var bridges multicavaxv1alpha1.MulticaAXBridgeList
	if err := r.List(ctx, &bridges, client.InNamespace(p.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAXBridges: %w", err)
	}
	var users []string
	for i := range bridges.Items {
		if listsProfile(&bridges.Items[i], p.Name) {
			users = append(users, bridges.Items[i].Name)
		}
	}
	slices.Sort(users)
	p.Status.Bridges = users

	msg := "valid; not listed by any MulticaAXBridge"
	if len(users) > 0 {
		msg = fmt.Sprintf("valid; listed by %d MulticaAXBridge(s)", len(users))
	}
	status, reason, msg := conditionFrom(validateProfile(&p), multicavaxv1alpha1.ReasonReady, msg)
	setCondition(&p.Status.Conditions, p.Generation, multicavaxv1alpha1.ConditionReady, status, reason, msg)
	p.Status.ObservedGeneration = p.Generation
	return ctrl.Result{}, updateStatus(ctx, r.Client, &p, *observed, p.Status)
}

// SetupWithManager registers the controller. A bridge change enqueues the
// profiles it lists. Update events map both the old and the new object, so a
// profile that stops being listed is enqueued too.
func (r *MulticaAXProfileReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaAXProfile{}).
		Watches(&multicavaxv1alpha1.MulticaAXBridge{}, handler.EnqueueRequestsFromMapFunc(profilesOfBridge)).
		Named("multicaaxprofile").
		Complete(r)
}

func profilesOfBridge(_ context.Context, obj client.Object) []reconcile.Request {
	br := obj.(*multicavaxv1alpha1.MulticaAXBridge)
	requests := make([]reconcile.Request, 0, len(br.Spec.Profiles))
	for _, p := range br.Spec.Profiles {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: br.Namespace, Name: p.Name}})
	}
	return requests
}

// MulticaAXAgentCredentialsReconciler reports agent credentials' resolved
// agent, their problems, and which bridges apply them.
type MulticaAXAgentCredentialsReconciler struct {
	client.Client
}

// Reconcile sets the credentials' Ready condition, status.agentID and
// status.bridges.
func (r *MulticaAXAgentCredentialsReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cr multicavaxv1alpha1.MulticaAXAgentCredentials
	if err := r.Get(ctx, req.NamespacedName, &cr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := cr.Status.DeepCopy()

	var bridges multicavaxv1alpha1.MulticaAXBridgeList
	if err := r.List(ctx, &bridges, client.InNamespace(cr.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAXBridges: %w", err)
	}
	var all multicavaxv1alpha1.MulticaAXAgentCredentialsList
	if err := r.List(ctx, &all, client.InNamespace(cr.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAXAgentCredentials: %w", err)
	}
	resolved, err := resolveCredentials(ctx, r.Client, sortedCredentials(all.Items))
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

	var res ctrl.Result
	err = own.Err
	if err != nil {
		res.RequeueAfter = registrationPoll
	} else if own.ConflictsWith != "" {
		err = conditionErrorf(multicavaxv1alpha1.ReasonAgentConflict,
			"the older agent credentials %q cover agent %q; these are left out", own.ConflictsWith, own.AgentID)
	}
	cr.Status.Bridges = nil
	if err == nil {
		for _, br := range bridges.Items {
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
	return res, updateStatus(ctx, r.Client, &cr, *observed, cr.Status)
}

// SetupWithManager registers the controller. A change to any credentials can
// change another's conflict, and a bridge change which bridges apply them, so
// both enqueue every credentials object in the namespace. agentIDFrom and
// agentRef sources are polled, not watched.
func (r *MulticaAXAgentCredentialsReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("multicaaxagentcredentials").
		Watches(&multicavaxv1alpha1.MulticaAXAgentCredentials{}, mapNamespace(r.Client, allCredentials)).
		Watches(&multicavaxv1alpha1.MulticaAXBridge{}, mapNamespace(r.Client, allCredentials)).
		Complete(r)
}

func allCredentials(_ client.Object, creds []multicavaxv1alpha1.MulticaAXAgentCredentials) []string {
	names := make([]string, 0, len(creds))
	for i := range creds {
		names = append(names, creds[i].Name)
	}
	return names
}
