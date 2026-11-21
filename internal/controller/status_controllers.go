package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
)

// The reconcilers here only write status. They are separate from the
// MulticaRuntime reconciler so that one writer computes each status from
// every runtime in the namespace, instead of runtimes racing to merge theirs.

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

// mapNamespace maps an event to the objects names returns, given the
// bindings in the event's namespace.
func mapNamespace(c client.Reader, names func(client.Object, []multicavaxv1alpha1.MulticaAgentBinding) []string) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		var list multicavaxv1alpha1.MulticaAgentBindingList
		if err := c.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list MulticaAgentBindings for watch mapping")
			return nil
		}
		var requests []reconcile.Request
		for _, name := range names(obj, list.Items) {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: obj.GetNamespace(), Name: name}})
		}
		return requests
	})
}

// MulticaRuntimeClassReconciler reports whether a class renders a config the
// worker's loader accepts.
type MulticaRuntimeClassReconciler struct {
	client.Client
	BridgeImage      string
	DefaultTaskImage string
}

// Reconcile sets the class's Accepted condition.
func (r *MulticaRuntimeClassReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var class multicavaxv1alpha1.MulticaRuntimeClass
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
func (r *MulticaRuntimeClassReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaRuntimeClass{}).
		Named("multicaruntimeclass").
		Complete(r)
}

// MulticaProfileReconciler reports whether a profile is valid on its own
// and which runtimes adopt it.
type MulticaProfileReconciler struct {
	client.Client
}

// Reconcile sets the profile's Ready condition and status.runtimes.
func (r *MulticaProfileReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p multicavaxv1alpha1.MulticaProfile
	if err := r.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := p.Status.DeepCopy()

	var runtimes multicavaxv1alpha1.MulticaRuntimeList
	if err := r.List(ctx, &runtimes, client.InNamespace(p.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaRuntimes: %w", err)
	}
	var bindings multicavaxv1alpha1.MulticaAgentBindingList
	if err := r.List(ctx, &bindings, client.InNamespace(p.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAgentBindings: %w", err)
	}
	var adopters []string
	for i := range runtimes.Items {
		if runtimeAdoptsProfile(&runtimes.Items[i], bindings.Items, p.Name) {
			adopters = append(adopters, runtimes.Items[i].Name)
		}
	}
	slices.Sort(adopters)
	p.Status.Runtimes = adopters

	status, reason, msg := conditionFrom(validateProfile(&p), multicavaxv1alpha1.ReasonReady, adoptionMessage(adopters))
	setCondition(&p.Status.Conditions, p.Generation, multicavaxv1alpha1.ConditionReady, status, reason, msg)
	p.Status.ObservedGeneration = p.Generation
	return ctrl.Result{}, updateStatus(ctx, r.Client, &p, *observed, p.Status)
}

func adoptionMessage(runtimes []string) string {
	if len(runtimes) == 0 {
		return "valid; not adopted by any MulticaRuntime"
	}
	return fmt.Sprintf("valid; adopted by %d MulticaRuntime(s)", len(runtimes))
}

// SetupWithManager registers the controller. Runtime and binding changes
// can change which runtimes adopt a profile. Update events map both the old
// and the new object, so a profile that stops being adopted is enqueued too.
func (r *MulticaProfileReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&multicavaxv1alpha1.MulticaProfile{}).
		Watches(&multicavaxv1alpha1.MulticaRuntime{}, mapNamespace(r.Client, profilesOfRuntime)).
		Watches(&multicavaxv1alpha1.MulticaAgentBinding{}, handler.EnqueueRequestsFromMapFunc(profileOfBinding)).
		Named("multicaprofile").
		Complete(r)
}

// profilesOfRuntime names the profiles a runtime adopts.
func profilesOfRuntime(obj client.Object, bindings []multicavaxv1alpha1.MulticaAgentBinding) []string {
	rt := obj.(*multicavaxv1alpha1.MulticaRuntime)
	return slices.Collect(maps.Keys(adoptedProfiles(rt, adoptedBindings(rt, bindings))))
}

func profileOfBinding(_ context.Context, obj client.Object) []reconcile.Request {
	b := obj.(*multicavaxv1alpha1.MulticaAgentBinding)
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: b.Namespace, Name: b.Spec.ProfileRef.Name}}}
}

// MulticaAgentBindingReconciler reports a binding's resolved agent, its
// problems, and which runtimes adopt it.
type MulticaAgentBindingReconciler struct {
	client.Client
}

// Reconcile sets the binding's Ready condition, status.agentID and
// status.runtimes.
func (r *MulticaAgentBindingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var b multicavaxv1alpha1.MulticaAgentBinding
	if err := r.Get(ctx, req.NamespacedName, &b); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	observed := b.Status.DeepCopy()

	var runtimes multicavaxv1alpha1.MulticaRuntimeList
	if err := r.List(ctx, &runtimes, client.InNamespace(b.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaRuntimes: %w", err)
	}
	var bindings multicavaxv1alpha1.MulticaAgentBindingList
	if err := r.List(ctx, &bindings, client.InNamespace(b.Namespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("list MulticaAgentBindings: %w", err)
	}

	var adopters []string
	conflict := ""
	for i := range runtimes.Items {
		rt := &runtimes.Items[i]
		if !selectorMatches(rt.Spec.AgentBindingSelector, &b) {
			continue
		}
		adopters = append(adopters, rt.Name)
		if conflict != "" {
			continue
		}
		resolved, err := resolveBindings(ctx, r.Client, adoptedBindings(rt, bindings.Items))
		if err != nil {
			return ctrl.Result{}, err
		}
		for _, rb := range resolved {
			if rb.Binding.Name == b.Name && rb.ConflictsWith != "" {
				conflict = fmt.Sprintf("MulticaRuntime %q adopts the older binding %q for agent %q; this binding is left out", rt.Name, rb.ConflictsWith, rb.AgentID)
			}
		}
	}
	slices.Sort(adopters)
	b.Status.Runtimes = adopters

	var res ctrl.Result
	id, err := resolveAgentID(ctx, r.Client, &b)
	if err != nil && !isConditionError(err) {
		return ctrl.Result{}, err
	}
	b.Status.AgentID = id
	if err == nil {
		err = r.checkProfile(ctx, &b)
	} else {
		res.RequeueAfter = registrationPoll
	}
	if err == nil && conflict != "" {
		err = conditionErrorf(multicavaxv1alpha1.ReasonAgentConflict, "%s", conflict)
	}
	if err != nil && !isConditionError(err) {
		return ctrl.Result{}, err
	}
	msg := fmt.Sprintf("agent %s; not adopted by any MulticaRuntime", id)
	if len(adopters) > 0 {
		msg = fmt.Sprintf("agent %s; adopted by %d MulticaRuntime(s)", id, len(adopters))
	}
	status, reason, msg := conditionFrom(err, multicavaxv1alpha1.ReasonReady, msg)
	setCondition(&b.Status.Conditions, b.Generation, multicavaxv1alpha1.ConditionReady, status, reason, msg)
	b.Status.ObservedGeneration = b.Generation
	return res, updateStatus(ctx, r.Client, &b, *observed, b.Status)
}

func (r *MulticaAgentBindingReconciler) checkProfile(ctx context.Context, b *multicavaxv1alpha1.MulticaAgentBinding) error {
	var p multicavaxv1alpha1.MulticaProfile
	err := r.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: b.Spec.ProfileRef.Name}, &p)
	if apierrors.IsNotFound(err) {
		return conditionErrorf(multicavaxv1alpha1.ReasonProfileUnavailable,
			"spec.profileRef: MulticaProfile %q not found in namespace %q", b.Spec.ProfileRef.Name, b.Namespace)
	}
	if err != nil {
		return fmt.Errorf("get MulticaProfile %q: %w", b.Spec.ProfileRef.Name, err)
	}
	return nil
}

// SetupWithManager registers the controller. A binding's change can change
// another's conflict, so it enqueues every binding in the namespace; runtime
// and profile changes enqueue the bindings they adopt or that name them.
// agentIDFrom sources are polled, not watched.
func (r *MulticaAgentBindingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("multicaagentbinding").
		Watches(&multicavaxv1alpha1.MulticaAgentBinding{}, mapNamespace(r.Client, allBindings)).
		Watches(&multicavaxv1alpha1.MulticaRuntime{}, mapNamespace(r.Client, bindingsOfRuntime)).
		Watches(&multicavaxv1alpha1.MulticaProfile{}, mapNamespace(r.Client, bindingsOfProfile)).
		Complete(r)
}

func allBindings(_ client.Object, bindings []multicavaxv1alpha1.MulticaAgentBinding) []string {
	return bindingNames(bindings, func(*multicavaxv1alpha1.MulticaAgentBinding) bool { return true })
}

// bindingsOfRuntime names the bindings a runtime's selector matches.
func bindingsOfRuntime(obj client.Object, bindings []multicavaxv1alpha1.MulticaAgentBinding) []string {
	sel := obj.(*multicavaxv1alpha1.MulticaRuntime).Spec.AgentBindingSelector
	return bindingNames(bindings, func(b *multicavaxv1alpha1.MulticaAgentBinding) bool { return selectorMatches(sel, b) })
}

// bindingsOfProfile names the bindings that name a profile.
func bindingsOfProfile(obj client.Object, bindings []multicavaxv1alpha1.MulticaAgentBinding) []string {
	return bindingNames(bindings, func(b *multicavaxv1alpha1.MulticaAgentBinding) bool { return b.Spec.ProfileRef.Name == obj.GetName() })
}

func bindingNames(bindings []multicavaxv1alpha1.MulticaAgentBinding, match func(*multicavaxv1alpha1.MulticaAgentBinding) bool) []string {
	var names []string
	for i := range bindings {
		if match(&bindings[i]) {
			names = append(names, bindings[i].Name)
		}
	}
	return names
}
