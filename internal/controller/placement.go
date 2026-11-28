package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
)

// workerFinalizer deletes a bridge's worker objects in other namespaces,
// which owner references cannot reach.
const workerFinalizer = "multica-ax.dev/worker"

// namespaceSelector returns nil when every namespace is allowed.
func namespaceSelector(class *multicavaxv1alpha1.MulticaAXBridgeClass) (labels.Selector, error) {
	a := class.Spec.AllowedBridgeNamespaces
	if a == nil || a.From != multicavaxv1alpha1.NamespacesFromSelector {
		return nil, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(a.Selector)
	if err != nil {
		return nil, fmt.Errorf("MulticaAXBridgeClass %s spec.allowedBridgeNamespaces.selector: %w", class.Name, err)
	}
	return selector, nil
}

type admission struct {
	Placement           workerPlacement
	CredentialNamespace string
}

// admitBridge returns a refusal as a *conditionError; a Revoke one also
// removes a running worker.
func admitBridge(ctx context.Context, c client.Reader, class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, watchNamespace string) (admission, error) {
	selector, err := namespaceSelector(class)
	if err != nil {
		return admission{}, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%v", err)
	}
	if selector != nil {
		ns := &metav1.PartialObjectMetadata{}
		ns.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Namespace"))
		if err := c.Get(ctx, client.ObjectKey{Name: br.Namespace}, ns); err != nil {
			return admission{}, fmt.Errorf("get Namespace %q: %w", br.Namespace, err)
		}
		if !selector.Matches(labels.Set(ns.GetLabels())) {
			return admission{}, &conditionError{Reason: multicavaxv1alpha1.ReasonBridgeNamespaceNotAllowed, Revoke: true,
				Message: fmt.Sprintf("MulticaAXBridgeClass %s spec.allowedBridgeNamespaces does not select namespace %q", class.Name, br.Namespace)}
		}
	}
	if err := checkWorkerNamespace(class, watchNamespace); err != nil {
		return admission{}, conditionErrorf(multicavaxv1alpha1.ReasonInvalidSpec, "%v", err)
	}
	if err := checkCredentialNamespace(class, br); err != nil {
		return admission{}, &conditionError{Reason: multicavaxv1alpha1.ReasonInvalidSpec, Revoke: true,
			Message: err.Error() + "; the worker is removed because its Role would cover other bridges' Secrets"}
	}
	adm := admission{Placement: placement(class, br), CredentialNamespace: credentialNamespace(class, br)}
	if err := workerNamespaceExists(ctx, c, class, adm.Placement); err != nil {
		return admission{}, err
	}
	return adm, nil
}

// checkWorkerNamespace rejects a workerNamespace the cache cannot see.
func checkWorkerNamespace(class *multicavaxv1alpha1.MulticaAXBridgeClass, watchNamespace string) error {
	if ns := class.Spec.WorkerNamespace; ns != "" && watchNamespace != "" && ns != watchNamespace {
		return fmt.Errorf("MulticaAXBridgeClass %s spec.workerNamespace %q is outside the operator's --watch-namespace %q; clear it, set it to %q, or watch all namespaces",
			class.Name, ns, watchNamespace, watchNamespace)
	}
	return nil
}

// checkCredentialNamespace keeps the worker's credential Role away from other
// bridges' Secrets, including the token copies in the workerNamespace.
func checkCredentialNamespace(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge) error {
	ns, credNS := class.Spec.WorkerNamespace, credentialNamespace(class, br)
	switch {
	case ns != "" && credNS == ns:
		return fmt.Errorf("the bridge's credential namespace %q (MulticaAXBridgeClass %s spec.credentialNamespace, or the bridge's namespace when unset) is the class's spec.workerNamespace: the worker Role would grant access to other bridges' token copies there; set spec.credentialNamespace to another namespace or create the bridge elsewhere",
			ns, class.Name)
	case ns == "" && credNS != br.Namespace:
		return sharedCredentialsError(class)
	}
	return nil
}

func checkSharedCredentials(class *multicavaxv1alpha1.MulticaAXBridgeClass) error {
	if class.Spec.CredentialNamespace != "" && class.Spec.WorkerNamespace == "" {
		return sharedCredentialsError(class)
	}
	return nil
}

func sharedCredentialsError(class *multicavaxv1alpha1.MulticaAXBridgeClass) error {
	return fmt.Errorf("MulticaAXBridgeClass %s sets spec.credentialNamespace %q without spec.workerNamespace: the worker, whose Role covers every bridge's Secrets there, would run in the bridge's namespace; the platform must set spec.workerNamespace",
		class.Name, class.Spec.CredentialNamespace)
}

func workerNamespaceExists(ctx context.Context, c client.Reader, class *multicavaxv1alpha1.MulticaAXBridgeClass, p workerPlacement) error {
	if !p.Remote {
		return nil
	}
	ns := &metav1.PartialObjectMetadata{}
	ns.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Namespace"))
	err := c.Get(ctx, client.ObjectKey{Name: p.Namespace}, ns)
	if apierrors.IsNotFound(err) || err == nil && ns.DeletionTimestamp != nil {
		return conditionErrorf(multicavaxv1alpha1.ReasonWorkerNamespaceMissing,
			"MulticaAXBridgeClass %s spec.workerNamespace %q does not exist or is being deleted; create it", class.Name, p.Namespace)
	}
	if err != nil {
		return fmt.Errorf("get Namespace %q: %w", p.Namespace, err)
	}
	return nil
}

func recordedWorker(br *multicavaxv1alpha1.MulticaAXBridge) *types.NamespacedName {
	d := br.Status.WorkerDeployment
	if d == nil {
		return nil
	}
	return &types.NamespacedName{Namespace: cmp.Or(d.Namespace, br.Namespace), Name: d.Name}
}

// workerLocations are the only places br's worker objects are ever deleted
// from, whatever labels objects elsewhere carry.
func (r *MulticaAXBridgeReconciler) workerLocations(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) ([]types.NamespacedName, error) {
	locations := []types.NamespacedName{{Namespace: br.Namespace, Name: workerName(br.Name)}}
	add := func(loc types.NamespacedName) {
		if !slices.Contains(locations, loc) {
			locations = append(locations, loc)
		}
	}
	class, err := bridgeClass(ctx, r.Client, br)
	switch {
	case err == nil:
		add(placement(class, br).location())
	case !isConditionError(err):
		return nil, err
	}
	if loc := recordedWorker(br); loc != nil {
		add(*loc)
	}
	return locations, nil
}

// removeWorkers with drain returns the first location whose Deployment is
// still terminating.
func (r *MulticaAXBridgeReconciler) removeWorkers(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, keep *types.NamespacedName, drain bool) (*types.NamespacedName, error) {
	locations, err := r.workerLocations(ctx, br)
	if err != nil {
		return nil, err
	}
	for _, loc := range locations {
		if keep != nil && loc == *keep {
			continue
		}
		terminating, err := r.removeWorker(ctx, br, loc, drain)
		if err != nil {
			return nil, err
		}
		if terminating {
			return &loc, nil
		}
	}
	return nil, nil
}

// removeWorker with drain deletes in the foreground and reports whether the
// Deployment is still terminating.
func (r *MulticaAXBridgeReconciler) removeWorker(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, loc types.NamespacedName, drain bool) (bool, error) {
	om := metav1.ObjectMeta{Namespace: loc.Namespace, Name: loc.Name}
	// Uncached: the cache holds only labelled objects in watched namespaces,
	// so a recorded worker that lost its labels would look gone.
	dep := &appsv1.Deployment{ObjectMeta: om}
	err := r.APIReader.Get(ctx, loc, dep)
	recorded := recordedWorker(br)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return false, fmt.Errorf("get Deployment %s: %w", loc, err)
	case managedBy(dep, br):
		if dep.DeletionTimestamp == nil {
			policy := metav1.DeletePropagationBackground
			if drain {
				policy = metav1.DeletePropagationForeground
			}
			if err := r.deleteManaged(ctx, br, dep, client.PropagationPolicy(policy)); err != nil {
				return false, err
			}
			ctrl.LoggerFrom(ctx).Info("deleted the worker Deployment", "deployment", loc.String())
		}
		if drain {
			if err := r.APIReader.Get(ctx, loc, dep); !apierrors.IsNotFound(err) {
				return err == nil, err
			}
		}
	case recorded != nil && *recorded == loc:
		cerr, _ := errors.AsType[*conditionError](workerConflict(ctx, br, "Deployment", dep)())
		return false, conditionErrorf(multicavaxv1alpha1.ReasonWorkerConflict,
			"the worker Deployment in status.workerDeployment could not be removed: %s", cerr.Message)
	}
	for _, name := range []string{loc.Name, configSecretName(loc.Name)} {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: loc.Namespace, Name: name}}
		err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(secret), secret)
		if err == nil {
			err = r.deleteManaged(ctx, br, secret)
		}
		if client.IgnoreNotFound(err) != nil {
			return false, err
		}
	}
	sa := &corev1.ServiceAccount{ObjectMeta: om}
	if err := r.APIReader.Get(ctx, loc, sa); apierrors.IsNotFound(err) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("get ServiceAccount %s: %w", loc, err)
	}
	return false, r.deleteManaged(ctx, br, sa)
}

func (r *MulticaAXBridgeReconciler) deleteJournalClaim(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, key types.NamespacedName) error {
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.APIReader.Get(ctx, key, pvc); apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		return fmt.Errorf("get PersistentVolumeClaim %s: %w", key, err)
	}
	return r.deleteManaged(ctx, br, pvc)
}

func (r *MulticaAXBridgeReconciler) deleteManaged(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, obj client.Object, opts ...client.DeleteOption) error {
	if !managedBy(obj, br) {
		return nil
	}
	uid := obj.GetUID()
	if err := r.Delete(ctx, obj, append(opts, client.Preconditions{UID: &uid})...); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete %T %s/%s: %w", obj, obj.GetNamespace(), obj.GetName(), err)
	}
	return nil
}

func (r *MulticaAXBridgeReconciler) removeFinalizer(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) error {
	if !controllerutil.RemoveFinalizer(br, workerFinalizer) {
		return nil
	}
	if err := r.Update(ctx, br); err != nil {
		return fmt.Errorf("remove the %s finalizer: %w", workerFinalizer, err)
	}
	return nil
}

// finalize deletes in the background so a slow Deployment does not hold the
// bridge.
func (r *MulticaAXBridgeReconciler) finalize(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(br, workerFinalizer) {
		return ctrl.Result{}, nil
	}
	observed := br.Status.DeepCopy()
	_, err := r.removeWorkers(ctx, br, nil, false)
	if err == nil {
		err = r.deleteCredentialRBAC(ctx, br, br.Status.CredentialNamespace)
	}
	if claim := br.Status.JournalClaim; err == nil && claim != nil {
		err = r.deleteJournalClaim(ctx, br, types.NamespacedName{Namespace: claim.Namespace, Name: claim.Name})
	}
	if cerr, ok := errors.AsType[*conditionError](err); ok {
		if err := r.setReady(ctx, br, observed, metav1.ConditionFalse, cerr.Reason, cerr.Message); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: secretResync}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.removeFinalizer(ctx, br)
}

// drained reports br's Deployment at loc as Pending while it terminates.
func (r *MulticaAXBridgeReconciler) drained(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, loc types.NamespacedName) error {
	dep := &appsv1.Deployment{}
	err := r.Get(ctx, loc, dep)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("get Deployment %s: %w", loc, err)
	case dep.DeletionTimestamp != nil && managedBy(dep, br):
		return conditionErrorf(multicavaxv1alpha1.ReasonPending, "waiting for the previous Deployment %s to terminate", loc)
	}
	return nil
}

func revokeScope(reason string) string {
	if reason == multicavaxv1alpha1.ReasonNoProfiles {
		return "its worker Deployment, ServiceAccount, copied Secret and config Secret are deleted until one does; " +
			"the MulticaRuntimes of its remaining profiles, its credential Role and RoleBinding, journal claim and runtime IDs ConfigMap are kept"
	}
	return "its worker Deployment, ServiceAccount, copied Secret and config Secret are deleted; " +
		"its credential Role and RoleBinding, journal claim, MulticaRuntimes, runtime IDs ConfigMap and Multica runtimes are kept"
}

// revoke keeps the Deployment recorded while it drains, so a quick re-allow
// cannot start a second worker.
func (r *MulticaAXBridgeReconciler) revoke(ctx context.Context, br *multicavaxv1alpha1.MulticaAXBridge, observed *multicavaxv1alpha1.MulticaAXBridgeStatus, cerr *conditionError) (ctrl.Result, error) {
	msg := cerr.Message + "; " + revokeScope(cerr.Reason)
	res := ctrl.Result{RequeueAfter: secretResync}
	if done := meta.FindStatusCondition(br.Status.Conditions, multicavaxv1alpha1.ConditionReady); done != nil && done.Message == msg &&
		br.Status.WorkerDeployment == nil && controllerutil.ContainsFinalizer(br, workerFinalizer) == keepsRemoteObjects(br) {
		if err := r.setReady(ctx, br, observed, metav1.ConditionFalse, cerr.Reason, msg); err != nil {
			return ctrl.Result{}, err
		}
		return res, nil
	}
	terminating, err := r.removeWorkers(ctx, br, nil, true)
	stuck, isStuck := errors.AsType[*conditionError](err)
	switch {
	case isStuck:
		msg = cerr.Message + "; " + stuck.Message
	case err != nil:
		return ctrl.Result{}, err
	case terminating != nil:
		msg += fmt.Sprintf("; waiting for %s to terminate", terminating)
		res.RequeueAfter = registrationPoll
	default:
		if !keepsRemoteObjects(br) {
			if err := r.removeFinalizer(ctx, br); err != nil {
				return ctrl.Result{}, err
			}
		}
		br.Status.WorkerDeployment, br.Status.WorkerSPIFFEID = nil, ""
	}
	if err := r.setReady(ctx, br, observed, metav1.ConditionFalse, cerr.Reason, msg); err != nil {
		return ctrl.Result{}, err
	}
	return res, nil
}

func remoteBridge(_ context.Context, obj client.Object) []reconcile.Request {
	l := obj.GetLabels()
	ns, name := l[bridgeNamespaceLabel], l[bridgeLabel]
	if ns == "" || name == "" || ns == obj.GetNamespace() {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}}
}

func (r *MulticaAXBridgeReconciler) namespaceBridges(ctx context.Context, ns client.Object) []reconcile.Request {
	requests := requestsOf(listBridges(ctx, r.Client, ns.GetName()))
	var classes multicavaxv1alpha1.MulticaAXBridgeClassList
	if err := r.List(ctx, &classes); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list MulticaAXBridgeClasses for watch mapping")
		return requests
	}
	var placing []string
	for _, class := range classes.Items {
		if class.Spec.WorkerNamespace == ns.GetName() {
			placing = append(placing, class.Name)
		}
	}
	if len(placing) == 0 {
		return requests
	}
	return append(requests, requestsOf(listBridges(ctx, r.Client, "", placing...))...)
}
