//go:build integration

// Copyright 2026 The Multica Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// PodCertificateRequest minting is a minimal copy of Substrate's
// internal/podidentity package (Apache-2.0, Copyright 2026 The Agent Substrate
// Authors), kept here because this repository must not import Substrate
// internal packages.

package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	certsv1 "k8s.io/api/certificates/v1"
	certsv1beta1 "k8s.io/api/certificates/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/utils/ptr"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/fayusohenson/multica-substrate/internal/substrate"
)

const (
	defaultAtespace            = "multica-it"
	defaultCredentialNamespace = "multica-system"
	defaultEgressURL           = "https://httpbin.org/anything"
	podIdentitySigner          = "podidentity.podcert.ate.dev/identity"
	serviceDNSLabel            = "podcert.ate.dev/canarying"
)

// cluster is one live kind cluster plus port-forwarded Substrate endpoints.
type cluster struct {
	client              kubernetes.Interface
	atespace            string
	credentialNamespace string
	fixtureImage        string
	opencodeRealImage   string
	egressURL           string

	apiEndpoint    string
	routerEndpoint string

	apiStop    chan struct{}
	routerStop chan struct{}
	apiPort    uint16
	routerPort uint16

	routerCertOnce bool
}

// Connects or skips with an actionable message; never fails for a missing cluster.
func newCluster(t *testing.T) *cluster {
	t.Helper()

	restCfg := loadRESTConfig(t)
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("build kubernetes client: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := client.Discovery().ServerVersion(); err != nil {
		t.Skipf("integration cluster unreachable (%v); run `mise run kind-up` or set KUBECONFIG", err)
	}
	for _, dep := range []struct{ namespace, name string }{
		{"ate-system", "ate-api-server"},
		{"ate-system", "atenet-router"},
	} {
		if _, err := client.AppsV1().Deployments(dep.namespace).Get(ctx, dep.name, metav1.GetOptions{}); err != nil {
			t.Skipf("Substrate is not installed (%s/%s: %v); run `mise run kind-up`", dep.namespace, dep.name, err)
		}
	}

	c := &cluster{
		client:              client,
		atespace:            envOr("INTEGRATION_ATESPACE", defaultAtespace),
		credentialNamespace: envOr("INTEGRATION_CREDENTIAL_NAMESPACE", defaultCredentialNamespace),
		fixtureImage:        fixtureImage(t),
		opencodeRealImage:   opencodeRealImage(t),
		egressURL:           envOr("INTEGRATION_EGRESS_URL", defaultEgressURL),
	}
	t.Cleanup(c.close)
	c.ensureCredentialPolicy(t)

	c.apiPort = c.forward(t, restCfg, "app=ate-api-server", 443)
	c.routerPort = c.forward(t, restCfg, "app=atenet-router", 8443)
	c.apiEndpoint = fmt.Sprintf("https://127.0.0.1:%d", c.apiPort)
	c.routerEndpoint = fmt.Sprintf("https://127.0.0.1:%d", c.routerPort)

	caFile := c.writeTrustBundle(t, "servicedns")
	tokenFile := c.writeServiceAccountToken(t)
	t.Setenv("SUBSTRATE_API_CA_FILE", caFile)
	t.Setenv("SUBSTRATE_API_TOKEN_FILE", tokenFile)
	t.Setenv("SUBSTRATE_ROUTER_CA_FILE", caFile)
	t.Setenv("SUBSTRATE_ROUTER_SERVER_NAME", "atenet-router.ate-system.svc")

	return c
}

func (c *cluster) close() {
	if c.apiStop != nil {
		close(c.apiStop)
		c.apiStop = nil
	}
	if c.routerStop != nil {
		close(c.routerStop)
		c.routerStop = nil
	}
}

func (c *cluster) config(t *testing.T) config.Config {
	t.Helper()
	var cfg config.Config
	cfg.Multica.ServerURL = "http://127.0.0.1:1"
	cfg.Multica.Token = "integration-pat"
	cfg.Multica.WorkspaceID = "integration-workspace"
	cfg.Multica.BridgeName = "integration"
	cfg.Multica.MaxConcurrency = 1
	cfg.Substrate.APIEndpoint = c.apiEndpoint
	cfg.Substrate.RouterEndpoint = c.routerEndpoint
	cfg.Substrate.Atespace = c.atespace
	cfg.Substrate.CredentialNamespace = c.credentialNamespace
	cfg.Substrate.ActorTTL = time.Hour
	cfg.Substrate.RunDeadline = 3 * time.Minute
	cfg.Substrate.SnapshotFidelity = "MEMORY"
	return cfg
}

// adapter returns the real ateapi client (not a fake).
func (c *cluster) adapter(t *testing.T, cfg config.Config) substrate.Client {
	t.Helper()
	client, err := substrate.NewAdapter(cfg, substrate.WithServerName("api.ate-system.svc"))
	if err != nil {
		t.Fatalf("connect to ateapi: %v", err)
	}
	t.Cleanup(func() {
		if closer, ok := client.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
	})
	return client
}

// ensureCredentialPolicy grants the atespace read access to the credential
// namespace. The credential provider loads the policy once at startup, so a
// fresh grant also requires a restart and rollout wait.
func (c *cluster) ensureCredentialPolicy(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	policy := substrate.NewK8sNamespacePolicy(c.client, os.Getenv("ATE_SYSTEM_NAMESPACE"))
	allowed, err := policy.Allowed(ctx, c.atespace)
	if err != nil && !errors.Is(err, substrate.ErrNotFound) {
		t.Fatalf("read namespace policy: %v", err)
	}
	for _, namespace := range allowed {
		if namespace == c.credentialNamespace {
			return
		}
	}
	if err := policy.EnsureAllowed(ctx, c.atespace, c.credentialNamespace); err != nil {
		t.Fatalf("grant %s read access to %s: %v", c.atespace, c.credentialNamespace, err)
	}

	deployments := c.client.AppsV1().Deployments("ate-system")
	if _, err := deployments.Get(ctx, "k8s-credential-provider", metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			return
		}
		t.Fatalf("get k8s-credential-provider: %v", err)
	}
	// Bump a restart marker so the Deployment rolls even when the ConfigMap
	// content alone would not trigger a new pod template hash.
	if _, err := deployments.Patch(ctx, "k8s-credential-provider", types.StrategicMergePatchType, []byte(
		`{"spec":{"template":{"metadata":{"annotations":{"multica-it/restarted-at":"`+time.Now().UTC().Format(time.RFC3339Nano)+`"}}}}}`,
	), metav1.PatchOptions{}); err != nil {
		t.Fatalf("restart k8s-credential-provider: %v", err)
	}
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer waitCancel()
	if err := wait.PollUntilContextTimeout(waitCtx, time.Second, 120*time.Second, true, func(ctx context.Context) (bool, error) {
		deployment, err := deployments.Get(ctx, "k8s-credential-provider", metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		return deployment.Status.ObservedGeneration >= deployment.Generation &&
			deployment.Status.UpdatedReplicas == deployment.Status.Replicas &&
			deployment.Status.AvailableReplicas == deployment.Status.Replicas, nil
	}); err != nil {
		t.Fatalf("wait for k8s-credential-provider rollout: %v", err)
	}
}

// routerClient returns a router HTTP client for the actor. It mints the
// podidentity client certificate lazily on first use.
func (c *cluster) routerClient(t *testing.T, cfg config.Config, actorName string) *http.Client {
	t.Helper()
	c.ensureRouterCertificate(t)
	client, err := substrate.NewActorHTTPClient(cfg, actorName, "opencode", fixturePassword)
	if err != nil {
		t.Fatalf("build router client: %v", err)
	}
	return client
}

// ensureRouterCertificate mints a client certificate for the
// ate-system/atenet-client identity and writes it in kubelet projection order
// (private key first, then the certificate chain).
func (c *cluster) ensureRouterCertificate(t *testing.T) {
	t.Helper()
	if c.routerCertOnce {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cert, err := requestCertificate(ctx, c.client, "multica-it", "ate-system", "atenet-client", 90*time.Second)
	if err != nil {
		t.Fatalf("mint router client certificate: %v", err)
	}
	key, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok {
		t.Fatalf("router client certificate has unexpected key type %T", cert.PrivateKey)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal router client key: %v", err)
	}
	var bundle []byte
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})...)
	for _, der := range cert.Certificate {
		bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	path := filepath.Join(t.TempDir(), "credential-bundle.pem")
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		t.Fatalf("write router client credential bundle: %v", err)
	}
	t.Setenv("SUBSTRATE_ROUTER_CLIENT_CERT_FILE", path)
	c.routerCertOnce = true
}

func (c *cluster) writeTrustBundle(t *testing.T, signer string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	bundles, err := c.client.CertificatesV1beta1().ClusterTrustBundles().List(ctx, metav1.ListOptions{
		LabelSelector: serviceDNSLabel + "=live",
	})
	if err != nil {
		t.Fatalf("list ClusterTrustBundles: %v", err)
	}
	var pemData strings.Builder
	for _, bundle := range bundles.Items {
		if bundle.Spec.SignerName != "servicedns.podcert.ate.dev/identity" {
			continue
		}
		pemData.WriteString(bundle.Spec.TrustBundle)
		if !strings.HasSuffix(bundle.Spec.TrustBundle, "\n") {
			pemData.WriteString("\n")
		}
	}
	if pemData.Len() == 0 {
		t.Fatalf("no servicedns ClusterTrustBundle with label %s=live", serviceDNSLabel)
	}
	path := filepath.Join(t.TempDir(), signer+"-ca.pem")
	if err := os.WriteFile(path, []byte(pemData.String()), 0o600); err != nil {
		t.Fatalf("write trust bundle: %v", err)
	}
	return path
}

// Mints an ate-client token with the audience ateapi trusts.
func (c *cluster) writeServiceAccountToken(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	token, err := c.client.CoreV1().ServiceAccounts("ate-system").CreateToken(ctx, "ate-client", &authv1.TokenRequest{
		Spec: authv1.TokenRequestSpec{Audiences: []string{"api.ate-system.svc"}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create ate-client token: %v", err)
	}
	path := filepath.Join(t.TempDir(), "ate-api-token")
	if err := os.WriteFile(path, []byte(token.Status.Token), 0o600); err != nil {
		t.Fatalf("write ateapi token: %v", err)
	}
	return path
}

func (c *cluster) forward(t *testing.T, restCfg *rest.Config, selector string, podPort int) uint16 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pods, err := c.client.CoreV1().Pods("ate-system").List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		t.Fatalf("list pods %s: %v", selector, err)
	}
	var podName string
	for _, pod := range pods.Items {
		if pod.Status.Phase == "Running" {
			podName = pod.Name
			break
		}
	}
	if podName == "" {
		t.Fatalf("no Running pod matching %s", selector)
	}

	req := c.client.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace("ate-system").
		Name(podName).
		SubResource("portforward")
	transport, upgrader, err := spdy.RoundTripperFor(restCfg)
	if err != nil {
		t.Fatalf("build SPDY transport: %v", err)
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, req.URL())

	stop := make(chan struct{})
	ready := make(chan struct{})
	// client-go writes the forwarder's stdout/stderr from one goroutine per
	// connection, so a plain strings.Builder races under -race once two
	// connections forward at once.
	var out syncWriter
	fw, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"},
		[]string{fmt.Sprintf("0:%d", podPort)}, stop, ready, &out, &out)
	if err != nil {
		t.Fatalf("port-forward %s: %v", podName, err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- fw.ForwardPorts() }()
	select {
	case <-ready:
	case err := <-errCh:
		t.Fatalf("port-forward %s: %v (%s)", podName, err, strings.TrimSpace(out.String()))
	case <-time.After(30 * time.Second):
		close(stop)
		t.Fatalf("port-forward %s did not become ready", podName)
	}
	ports, err := fw.GetPorts()
	if err != nil || len(ports) == 0 {
		close(stop)
		t.Fatalf("port-forward %s returned no ports: %v", podName, err)
	}

	switch selector {
	case "app=ate-api-server":
		c.apiStop = stop
	case "app=atenet-router":
		c.routerStop = stop
	}
	return ports[0].Local
}

// syncWriter is a mutex-guarded strings.Builder for the port forwarder's
// stdout/stderr; client-go writes those from one goroutine per connection.
type syncWriter struct {
	mu sync.Mutex
	b  strings.Builder
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (w *syncWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.String()
}

// KUBECONFIG, then .state/.kubeconfig, then ~/.kube/config.
func loadRESTConfig(t *testing.T) *rest.Config {
	t.Helper()
	path := os.Getenv("KUBECONFIG")
	if path == "" {
		if local := filepath.Join(repoRoot(t), ".state", ".kubeconfig"); fileExists(local) {
			path = local
		} else if home, err := os.UserHomeDir(); err == nil {
			path = filepath.Join(home, ".kube", "config")
		}
	}
	if path == "" || !fileExists(path) {
		t.Skip("no kubeconfig found; run `mise run kind-up` or set KUBECONFIG")
	}
	contextName := os.Getenv("INTEGRATION_KUBE_CONTEXT")
	if contextName == "" {
		contextName = "kind-" + envOr("KIND_CLUSTER_NAME", "multica-it")
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: path},
		&clientcmd.ConfigOverrides{CurrentContext: contextName},
	).ClientConfig()
	if err != nil {
		t.Skipf("load kubeconfig context %q: %v", contextName, err)
	}
	return cfg
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	return filepath.Clean(filepath.Join(dir, "..", ".."))
}

func fixtureImage(t *testing.T) string {
	return stateImage(t, "INTEGRATION_FIXTURE_IMAGE", ".fixture-agent-image")
}

// Digest-pinned real-OpenCode image; empty when not provisioned.
func opencodeRealImage(t *testing.T) string {
	return stateImage(t, "INTEGRATION_OPENCODE_IMAGE", ".opencode-real-image")
}

// stateImage resolves a digest-pinned image: the given environment variable
// first, then the .state file kind-up writes, else empty when not provisioned.
func stateImage(t *testing.T, env, file string) string {
	t.Helper()
	if image := strings.TrimSpace(os.Getenv(env)); image != "" {
		return image
	}
	path := filepath.Join(repoRoot(t), ".state", file)
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

// Mirrors Substrate's internal/podidentity: create the request, wait for issuance, delete.
func requestCertificate(ctx context.Context, clientset kubernetes.Interface, requester, namespace, serviceAccount string, timeout time.Duration) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("generating key: %w", err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("creating stub CSR: %w", err)
	}

	pcr := &certsv1.PodCertificateRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: requester + "-", Namespace: namespace},
		Spec: certsv1.PodCertificateRequestSpec{
			SignerName:           podIdentitySigner,
			PodName:              requester,
			PodUID:               uuid.NewUUID(),
			ServiceAccountName:   serviceAccount,
			ServiceAccountUID:    uuid.NewUUID(),
			NodeName:             types.NodeName(requester),
			NodeUID:              uuid.NewUUID(),
			MaxExpirationSeconds: ptr.To(int32(24 * 60 * 60)),
			StubPKCS10Request:    csr,
		},
	}
	pcrClient, err := podCertificateRequests(clientset, namespace)
	if err != nil {
		return tls.Certificate{}, err
	}
	name, err := pcrClient.create(ctx, pcr)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("creating PodCertificateRequest in %s: %w", namespace, err)
	}
	defer func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = pcrClient.delete(delCtx, name)
	}()

	var chainPEM string
	err = wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, timeout, true, func(ctx context.Context) (bool, error) {
		status, err := pcrClient.status(ctx, name)
		if err != nil {
			return false, err
		}
		for _, condition := range status.Conditions {
			if condition.Status != metav1.ConditionTrue {
				continue
			}
			switch condition.Type {
			case certsv1.PodCertificateRequestConditionTypeIssued:
				chainPEM = status.CertificateChain
				return true, nil
			case certsv1.PodCertificateRequestConditionTypeDenied, certsv1.PodCertificateRequestConditionTypeFailed:
				return false, fmt.Errorf("%s: %s: %s", condition.Type, condition.Reason, condition.Message)
			}
		}
		return false, nil
	})
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("waiting for PodCertificateRequest %s/%s to be issued: %w", namespace, name, err)
	}

	cert := tls.Certificate{PrivateKey: key}
	for rest := []byte(chainPEM); ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		cert.Certificate = append(cert.Certificate, block.Bytes)
	}
	if len(cert.Certificate) == 0 {
		return tls.Certificate{}, fmt.Errorf("PodCertificateRequest %s/%s was issued with no certificates", namespace, name)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("parsing the issued leaf certificate: %w", err)
	}
	if !key.PublicKey.Equal(leaf.PublicKey) {
		return tls.Certificate{}, fmt.Errorf("the issued certificate does not carry the requested public key")
	}
	cert.Leaf = leaf
	return cert, nil
}

type pcrClient struct {
	clientset kubernetes.Interface
	namespace string
	v1        bool
}

func podCertificateRequests(clientset kubernetes.Interface, namespace string) (*pcrClient, error) {
	for _, version := range []string{"v1", "v1beta1"} {
		resources, err := clientset.Discovery().ServerResourcesForGroupVersion("certificates.k8s.io/" + version)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("discovering PodCertificateRequest %s: %w", version, err)
		}
		for _, resource := range resources.APIResources {
			if resource.Name == "podcertificaterequests" {
				return &pcrClient{clientset: clientset, namespace: namespace, v1: version == "v1"}, nil
			}
		}
	}
	return nil, fmt.Errorf("the cluster serves neither v1 nor v1beta1 PodCertificateRequest")
}

func (c *pcrClient) create(ctx context.Context, pcr *certsv1.PodCertificateRequest) (string, error) {
	if c.v1 {
		created, err := c.clientset.CertificatesV1().PodCertificateRequests(c.namespace).Create(ctx, pcr, metav1.CreateOptions{})
		if err != nil {
			return "", err
		}
		return created.Name, nil
	}
	beta := &certsv1beta1.PodCertificateRequest{
		ObjectMeta: pcr.ObjectMeta,
		Spec: certsv1beta1.PodCertificateRequestSpec{
			SignerName:           pcr.Spec.SignerName,
			PodName:              pcr.Spec.PodName,
			PodUID:               pcr.Spec.PodUID,
			ServiceAccountName:   pcr.Spec.ServiceAccountName,
			ServiceAccountUID:    pcr.Spec.ServiceAccountUID,
			NodeName:             pcr.Spec.NodeName,
			NodeUID:              pcr.Spec.NodeUID,
			MaxExpirationSeconds: pcr.Spec.MaxExpirationSeconds,
			StubPKCS10Request:    pcr.Spec.StubPKCS10Request,
		},
	}
	created, err := c.clientset.CertificatesV1beta1().PodCertificateRequests(c.namespace).Create(ctx, beta, metav1.CreateOptions{})
	if err != nil {
		return "", err
	}
	return created.Name, nil
}

func (c *pcrClient) status(ctx context.Context, name string) (certsv1.PodCertificateRequestStatus, error) {
	if c.v1 {
		pcr, err := c.clientset.CertificatesV1().PodCertificateRequests(c.namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return certsv1.PodCertificateRequestStatus{}, err
		}
		return pcr.Status, nil
	}
	pcr, err := c.clientset.CertificatesV1beta1().PodCertificateRequests(c.namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return certsv1.PodCertificateRequestStatus{}, err
	}
	return certsv1.PodCertificateRequestStatus(pcr.Status), nil
}

func (c *pcrClient) delete(ctx context.Context, name string) error {
	if c.v1 {
		return c.clientset.CertificatesV1().PodCertificateRequests(c.namespace).Delete(ctx, name, metav1.DeleteOptions{})
	}
	return c.clientset.CertificatesV1beta1().PodCertificateRequests(c.namespace).Delete(ctx, name, metav1.DeleteOptions{})
}
