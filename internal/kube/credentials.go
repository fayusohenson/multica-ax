// Package kube holds the bridge's Kubernetes-side helpers: reading and writing
// the Secrets that back egress credentials and their opt-in annotations, the
// k8s.io credential provider's namespace policy, and the provider Deployment
// restart. The Secrets' names and inventory live in config.
package kube

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// ErrNotFound is returned when a Secret or the namespace policy does not exist.
var ErrNotFound = errors.New("kube: not found")

// ErrSecretKeyMissing is returned when a Secret exists but lacks the
// requested key.
var ErrSecretKeyMissing = errors.New("kube: secret key missing")

// PlaceholderSecretValue is what setup writes into a credential Secret the
// operator has not populated yet; `setup --check` warns when it finds it.
const PlaceholderSecretValue = "PLACEHOLDER-ROTATE-ME"

// Credentials manages the Secrets that egress credential URIs reference.
type Credentials interface {
	// EnsureSecret creates or updates the Secret so key holds value.
	EnsureSecret(ctx context.Context, ns, name, key, value string) error
	// EnsureSecretIfKeyAbsent sets key to value only if the key is absent,
	// creating the Secret if needed. When the key is already present it is
	// left untouched and its value is returned with present=true.
	EnsureSecretIfKeyAbsent(ctx context.Context, ns, name, key, value string) (existing string, present bool, err error)
	// GetSecret returns the value of key in the Secret.
	GetSecret(ctx context.Context, ns, name, key string) (string, error)
	// GetSecretWithAnnotations also returns the Secret's annotations.
	GetSecretWithAnnotations(ctx context.Context, ns, name, key string) (string, map[string]string, error)
	// DeleteSecret deletes the Secret; a missing Secret is not an error.
	DeleteSecret(ctx context.Context, ns, name string) error
}

type secretCredentials struct {
	clientset kubernetes.Interface
}

// NewK8sCredentials returns a Credentials backed by clientset.
func NewK8sCredentials(clientset kubernetes.Interface) Credentials {
	return &secretCredentials{clientset: clientset}
}

// Bounds for retrying writes that lost a race (Conflict or AlreadyExists).
const (
	ensureAttempts     = 5
	conflictRetryDelay = 100 * time.Millisecond
)

func retryLostRace(ctx context.Context, what string, attempt func() (done bool, err error)) error {
	for range ensureAttempts {
		done, err := attempt()
		if err != nil || done {
			return err
		}
		select {
		case <-time.After(conflictRetryDelay):
		case <-ctx.Done():
			return fmt.Errorf("kube: %s: %w", what, ctx.Err())
		}
	}
	return fmt.Errorf("kube: %s: conflict persists after %d attempts", what, ensureAttempts)
}

// A lost race is retried against fresh state: this path also blanks task
// tokens, so it must never silently leave the previous value in place.
func (c *secretCredentials) EnsureSecret(ctx context.Context, ns, name, key, value string) error {
	return retryLostRace(ctx, fmt.Sprintf("update secret %s/%s", ns, name), func() (bool, error) {
		_, _, done, err := c.ensureSecretOnce(ctx, ns, name, key, value, false)
		return done, err
	})
}

// Setup's placeholder path relies on this never clobbering a real credential
// written concurrently.
func (c *secretCredentials) EnsureSecretIfKeyAbsent(ctx context.Context, ns, name, key, value string) (string, bool, error) {
	var existing string
	var present bool
	err := retryLostRace(ctx, fmt.Sprintf("ensure secret %s/%s", ns, name), func() (bool, error) {
		var done bool
		var err error
		existing, present, done, err = c.ensureSecretOnce(ctx, ns, name, key, value, true)
		return done, err
	})
	if err != nil {
		return "", false, err
	}
	return existing, present, nil
}

// ensureSecretOnce reports done=false when a concurrent writer won the round.
func (c *secretCredentials) ensureSecretOnce(ctx context.Context, ns, name, key, value string, keepExisting bool) (existing string, present, done bool, err error) {
	secrets := c.clientset.CoreV1().Secrets(ns)
	secret, err := secrets.Get(ctx, name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Data:       map[string][]byte{key: []byte(value)},
		}
		if _, err := secrets.Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			if k8serrors.IsAlreadyExists(err) {
				return "", false, false, nil
			}
			return "", false, false, fmt.Errorf("kube: create secret %s/%s: %w", ns, name, err)
		}
		return "", false, true, nil
	case err != nil:
		return "", false, false, fmt.Errorf("kube: get secret %s/%s: %w", ns, name, err)
	}

	if v, ok := secret.Data[key]; ok && keepExisting {
		return string(v), true, true, nil
	}
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	secret.Data[key] = []byte(value)
	if _, err := secrets.Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		if k8serrors.IsConflict(err) {
			return "", false, false, nil
		}
		return "", false, false, fmt.Errorf("kube: update secret %s/%s: %w", ns, name, err)
	}
	return "", false, true, nil
}

func (c *secretCredentials) GetSecret(ctx context.Context, ns, name, key string) (string, error) {
	value, _, err := c.GetSecretWithAnnotations(ctx, ns, name, key)
	return value, err
}

func (c *secretCredentials) GetSecretWithAnnotations(ctx context.Context, ns, name, key string) (string, map[string]string, error) {
	secret, err := c.clientset.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return "", nil, ErrNotFound
	}
	if err != nil {
		return "", nil, fmt.Errorf("kube: get secret %s/%s: %w", ns, name, err)
	}
	if b, ok := secret.Data[key]; ok {
		return string(b), secret.Annotations, nil
	}
	return "", nil, fmt.Errorf("kube: secret %s/%s missing key %q: %w", ns, name, key, ErrSecretKeyMissing)
}

func (c *secretCredentials) DeleteSecret(ctx context.Context, ns, name string) error {
	err := c.clientset.CoreV1().Secrets(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("kube: delete secret %s/%s: %w", ns, name, err)
	}
	return nil
}
