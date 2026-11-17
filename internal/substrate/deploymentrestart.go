package substrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// DeploymentRestarter restarts one Deployment. setup uses it to reload the
// k8s.io credential provider after a namespace-policy change, replacing the
// manual `kubectl rollout restart` step.
type DeploymentRestarter interface {
	RestartDeployment(ctx context.Context, namespace, name string) error
}

type k8sDeploymentRestarter struct {
	clientset kubernetes.Interface
}

// NewK8sDeploymentRestarter constructs a DeploymentRestarter backed by a
// Kubernetes clientset (any kubernetes.Interface, including the fake in
// tests).
func NewK8sDeploymentRestarter(clientset kubernetes.Interface) DeploymentRestarter {
	return &k8sDeploymentRestarter{clientset: clientset}
}

// RestartDeployment performs the same patch `kubectl rollout restart` does:
// stamp the pod template's restartedAt annotation, which changes the pod
// template hash and makes the rollout controller replace every pod. It needs
// get/patch on the deployment (the chart's credential-provider Role grants
// both, name-scoped); a forbidden call is surfaced so setup can tell the
// operator to restart manually.
func (r *k8sDeploymentRestarter) RestartDeployment(ctx context.Context, namespace, name string) error {
	if name == "" {
		return errors.New("substrate: restart deployment: no deployment name configured")
	}
	patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"multica-substrate/restartedAt":%q}}}}}`,
		time.Now().UTC().Format(time.RFC3339))
	if _, err := r.clientset.AppsV1().Deployments(namespace).Patch(ctx, name,
		types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("substrate: restart deployment %s/%s: %w", namespace, name, err)
	}
	return nil
}
