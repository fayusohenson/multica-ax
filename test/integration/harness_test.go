//go:build integration

// requestCertificate is a minimal copy of Substrate's internal/podidentity
// (Apache-2.0, Copyright 2026 The Agent Substrate Authors); this repository
// must not import Substrate internals.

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
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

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

	"github.com/fayusohenson/multica-ax/internal/ax"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

const (
	ateSystem                  = "ate-system"
	defaultAtespace            = "multica-it"
	defaultCredentialNamespace = "multica-system"
	defaultAXNamespace         = "ax-it"
	defaultEgressURL           = "https://httpbin.org/anything"
	podIdentitySigner          = "podidentity.podcert.ate.dev/identity"
	serviceDNSSigner           = "servicedns.podcert.ate.dev/identity"
	serviceDNSLabel            = "podcert.ate.dev/canarying"
	routerServerName           = "atenet-router.ate-system.svc"
	credentialProvider         = "k8s-credential-provider"
)

// cluster is a live kind cluster with port-forwarded ax-server and router
// endpoints.
type cluster struct {
	client                 kubernetes.Interface
	restCfg                *rest.Config
	atespace               string
	credentialNamespace    string
	fixtureImage           string
	opencodeMockModelImage string
	egressURL              string

	// axEndpoint is ax-server's plaintext gRPC, port-forwarded to loopback.
	axEndpoint string
	// routerEndpoint is the router's CONNECT-TLS listener (ATENET_ROUTER_ENDPOINT).
	routerEndpoint string
	// ingressEndpoint is the router's regular HTTPS ingress, which forwards to task port 80.
	ingressEndpoint string
	caFile          string
	routerCert      *tls.Certificate
}

// newCluster connects to the integration cluster, or skips when it is not
// available.
func newCluster(t *testing.T) *cluster {
	t.Helper()
	restCfg := loadRESTConfig(t)
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("build kubernetes client: %v", err)
	}
	if _, err := client.Discovery().ServerVersion(); err != nil {
		t.Skipf("integration cluster unreachable (%v); run `mise run kind-up` or set KUBECONFIG", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	axNamespace := envOr("INTEGRATION_AX_NAMESPACE", defaultAXNamespace)
	for _, dep := range []struct{ namespace, name string }{
		{axNamespace, "ax-server"},
		{ateSystem, "atenet-router"},
	} {
		if _, err := client.AppsV1().Deployments(dep.namespace).Get(ctx, dep.name, metav1.GetOptions{}); err != nil {
			t.Skipf("AX is not installed (%s/%s: %v); run `mise run kind-up`", dep.namespace, dep.name, err)
		}
	}

	c := &cluster{
		client:                 client,
		restCfg:                restCfg,
		atespace:               envOr("INTEGRATION_ATESPACE", defaultAtespace),
		credentialNamespace:    envOr("INTEGRATION_CREDENTIAL_NAMESPACE", defaultCredentialNamespace),
		fixtureImage:           stateImage(t, "INTEGRATION_FIXTURE_IMAGE", ".fixture-agent-image"),
		opencodeMockModelImage: stateImage(t, "INTEGRATION_OPENCODE_MOCK_MODEL_IMAGE", ".opencode-mock-model-image"),
		egressURL:              envOr("INTEGRATION_EGRESS_URL", defaultEgressURL),
	}
	c.ensureCredentialPolicy(t)

	c.axEndpoint = "grpc://127.0.0.1:" + c.forward(t, axNamespace, "app.kubernetes.io/name=ax-server", 8080)
	c.routerEndpoint = "https://127.0.0.1:" + c.forward(t, ateSystem, "app=atenet-router", 8444)
	c.ingressEndpoint = "https://127.0.0.1:" + c.forward(t, ateSystem, "app=atenet-router", 8443)

	// The bridge's router dialer reads its TLS inputs from the environment.
	c.caFile = c.writeTrustBundle(t)
	t.Setenv("ATENET_ROUTER_CA_FILE", c.caFile)
	t.Setenv("ATENET_ROUTER_SERVER_NAME", routerServerName)
	return c
}

// config returns a config with every cluster-derived field filled in.
func (c *cluster) config() config.Config {
	var cfg config.Config
	cfg.Multica.ServerURL = "http://127.0.0.1:1"
	cfg.Multica.Token = fixturePAT
	cfg.Multica.WorkspaceID = "integration-workspace"
	cfg.Multica.BridgeName = "integration"
	cfg.Multica.MaxConcurrency = 1
	cfg.AX.ServerEndpoint = c.axEndpoint
	cfg.AX.Atespace = c.atespace
	cfg.AX.TaskTTL = time.Hour
	cfg.AX.RunDeadline = 3 * time.Minute
	cfg.Atenet.RouterEndpoint = c.routerEndpoint
	cfg.Credentials.Namespace = c.credentialNamespace
	return cfg
}

// axClient dials ax-server and closes the connection at cleanup.
func (c *cluster) axClient(ctx context.Context, t *testing.T) ax.Client {
	t.Helper()
	client, closeAX, err := ax.NewClient(c.axEndpoint)
	if err != nil {
		t.Fatalf("connect to ax-server: %v", err)
	}
	t.Cleanup(closeAX)
	return client
}

// actorClient returns an HTTP client for a task's agent server through the
// router's CONNECT tunnel, built the same way the bridge builds it.
func (c *cluster) actorClient(t *testing.T, taskName, password string) *http.Client {
	t.Helper()
	endpoint, err := connectEndpoint(c.routerEndpoint)
	if err != nil {
		t.Fatalf("resolve router CONNECT endpoint: %v", err)
	}
	c.ensureRouterCertificate(t)
	client, err := ax.NewActorHTTPClient(ax.RouterConfig{
		ConnectEndpoint: endpoint,
		Atespace:        c.atespace,
		Actor:           taskName,
		Password:        password,
	})
	if err != nil {
		t.Fatalf("build CONNECT-tunnel client: %v", err)
	}
	return client
}

// ingressClient returns an HTTP client for the router's regular ingress.
// Callers select the task with the ate-target-actor header.
func (c *cluster) ingressClient(t *testing.T) *http.Client {
	t.Helper()
	c.ensureRouterCertificate(t)
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	pemBytes, err := os.ReadFile(c.caFile)
	if err != nil {
		t.Fatalf("read router CA file: %v", err)
	}
	if !roots.AppendCertsFromPEM(pemBytes) {
		t.Fatalf("router CA file %q contains no valid certificates", c.caFile)
	}
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS12,
				RootCAs:      roots,
				Certificates: []tls.Certificate{*c.routerCert},
				ServerName:   routerServerName,
			},
		},
		Timeout: 30 * time.Second,
	}
}

// connectEndpoint mirrors cmd/multica-ax: strip the scheme and default the port.
func connectEndpoint(routerEndpoint string) (string, error) {
	u, err := url.Parse(strings.TrimRight(routerEndpoint, "/"))
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("parse router endpoint %q: %w", routerEndpoint, err)
	}
	if u.Port() != "" {
		return u.Host, nil
	}
	return u.Hostname() + ":" + strconv.Itoa(ax.DefaultRouterConnectPort), nil
}

// ensureCredentialPolicy lets the atespace read the credential namespace. The
// provider loads the policy only at startup, so a new grant restarts it.
func (c *cluster) ensureCredentialPolicy(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()

	policy := kube.NewK8sNamespacePolicy(c.client, ateSystem)
	allowed, err := policy.Allowed(ctx, c.atespace)
	if err != nil && !errors.Is(err, kube.ErrNotFound) {
		t.Fatalf("read namespace policy: %v", err)
	}
	if slices.Contains(allowed, c.credentialNamespace) {
		return
	}
	if err := policy.EnsureAllowed(ctx, c.atespace, c.credentialNamespace); err != nil {
		t.Fatalf("grant %s read access to %s: %v", c.atespace, c.credentialNamespace, err)
	}

	deployments := c.client.AppsV1().Deployments(ateSystem)
	if _, err := deployments.Get(ctx, credentialProvider, metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			return
		}
		t.Fatalf("get %s: %v", credentialProvider, err)
	}
	patch := `{"spec":{"template":{"metadata":{"annotations":{"multica-it/restarted-at":"` + time.Now().UTC().Format(time.RFC3339Nano) + `"}}}}}`
	if _, err := deployments.Patch(ctx, credentialProvider, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		t.Fatalf("restart %s: %v", credentialProvider, err)
	}
	if err := wait.PollUntilContextTimeout(ctx, time.Second, 120*time.Second, true, func(ctx context.Context) (bool, error) {
		d, err := deployments.Get(ctx, credentialProvider, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		return d.Status.ObservedGeneration >= d.Generation &&
			d.Status.UpdatedReplicas == d.Status.Replicas &&
			d.Status.AvailableReplicas == d.Status.Replicas, nil
	}); err != nil {
		t.Fatalf("wait for %s rollout: %v", credentialProvider, err)
	}
}

// ensureRouterCertificate mints a client certificate for the
// ate-system/atenet-client identity and writes it as a kubelet-style
// credential bundle (key first, then the chain). It must run on the test
// goroutine because it calls t.Setenv.
func (c *cluster) ensureRouterCertificate(t *testing.T) {
	t.Helper()
	if c.routerCert != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cert, err := requestCertificate(ctx, c.client, "multica-it", ateSystem, "atenet-client", 90*time.Second)
	if err != nil {
		t.Fatalf("mint router client certificate: %v", err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatalf("marshal router client key: %v", err)
	}
	bundle := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	for _, der := range cert.Certificate {
		bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	path := filepath.Join(t.TempDir(), "credential-bundle.pem")
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		t.Fatalf("write router client credential bundle: %v", err)
	}
	t.Setenv("ATENET_ROUTER_CLIENT_CERT_FILE", path)
	c.routerCert = &cert
}

func (c *cluster) writeTrustBundle(t *testing.T) string {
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
		if bundle.Spec.SignerName != serviceDNSSigner {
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
	path := filepath.Join(t.TempDir(), "servicedns-ca.pem")
	if err := os.WriteFile(path, []byte(pemData.String()), 0o600); err != nil {
		t.Fatalf("write trust bundle: %v", err)
	}
	return path
}

// forward port-forwards a running pod's port until cleanup and returns the
// local port.
func (c *cluster) forward(t *testing.T, namespace, selector string, podPort int) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pods, err := c.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		t.Fatalf("list pods %s/%s: %v", namespace, selector, err)
	}
	var podName string
	for _, pod := range pods.Items {
		if pod.Status.Phase == "Running" {
			podName = pod.Name
			break
		}
	}
	if podName == "" {
		t.Fatalf("no Running pod matching %s/%s", namespace, selector)
	}

	req := c.client.CoreV1().RESTClient().Post().
		Resource("pods").Namespace(namespace).Name(podName).SubResource("portforward")
	transport, upgrader, err := spdy.RoundTripperFor(c.restCfg)
	if err != nil {
		t.Fatalf("build SPDY transport: %v", err)
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, req.URL())

	stop := make(chan struct{})
	ready := make(chan struct{})
	// client-go writes the forwarder's output from one goroutine per connection.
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
	t.Cleanup(func() { close(stop) })
	return strconv.Itoa(int(ports[0].Local))
}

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

// loadRESTConfig tries KUBECONFIG, then .state/.kubeconfig, then ~/.kube/config.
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
	contextName := envOr("INTEGRATION_KUBE_CONTEXT", "kind-"+envOr("KIND_CLUSTER_NAME", "multica-it"))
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

// stateImage returns the digest-pinned image from env, else from the .state
// file kind-up writes, else "".
func stateImage(t *testing.T, env, file string) string {
	t.Helper()
	if image := strings.TrimSpace(os.Getenv(env)); image != "" {
		return image
	}
	data, err := os.ReadFile(filepath.Join(repoRoot(t), ".state", file))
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

// requestCertificate creates a PodCertificateRequest, waits for issuance, and
// deletes the request.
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
			MaxExpirationSeconds: new(int32(24 * 60 * 60)),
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
		return tls.Certificate{}, errors.New("the issued certificate does not carry the requested public key")
	}
	cert.Leaf = leaf
	return cert, nil
}

// pcrClient serves PodCertificateRequest from certificates.k8s.io v1 or v1beta1.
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
	return nil, errors.New("the cluster serves neither v1 nor v1beta1 PodCertificateRequest")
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
