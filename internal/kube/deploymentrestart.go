package kube

import (
	"context"
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// DeploymentRestarter restarts one Deployment.
type DeploymentRestarter interface {
	RestartDeployment(ctx context.Context, namespace, name string) error
}

type k8sDeploymentRestarter struct {
	clientset kubernetes.Interface
}

// NewK8sDeploymentRestarter returns a DeploymentRestarter backed by clientset.
func NewK8sDeploymentRestarter(clientset kubernetes.Interface) DeploymentRestarter {
	return &k8sDeploymentRestarter{clientset: clientset}
}

// RestartDeployment applies the same pod-template annotation patch as
// `kubectl rollout restart`. It needs get/patch on the Deployment; errors are
// returned so callers can ask for a manual restart.
func (r *k8sDeploymentRestarter) RestartDeployment(ctx context.Context, namespace, name string) error {
	if name == "" {
		return errors.New("kube: restart deployment: no deployment name configured")
	}
	patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"multica-ax/restartedAt":%q}}}}}`,
		time.Now().UTC().Format(time.RFC3339))
	if _, err := r.clientset.AppsV1().Deployments(namespace).Patch(ctx, name,
		types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("kube: restart deployment %s/%s: %w", namespace, name, err)
	}
	return nil
}
