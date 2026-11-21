// Package kube holds the bridge's Kubernetes-side helpers: the Secrets that
// back egress credentials and their deterministic names, the task env
// projection, the k8s.io credential provider's namespace policy, and the
// provider Deployment restart.
package kube

import "errors"

// ErrNotFound is returned when a Secret or the namespace policy does not exist.
var ErrNotFound = errors.New("kube: not found")
