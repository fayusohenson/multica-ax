package ax

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	testAtespace = "atespace-1"
	testActor    = "task-1"
	testPassword = "sekrit"

	// testRouterAddr is the endpoint the client believes it dials; the
	// in-memory listener ignores it, but its host selects the TLS server name.
	testRouterAddr = "127.0.0.1:8444"
)

var testBasicAuth = "Basic " + base64.StdEncoding.EncodeToString([]byte(basicAuthUser+":"+testPassword))

// testCA is a throwaway CA that issues one server and one client certificate.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key}
}

// issue returns a leaf certificate for usage, as PEM cert and key.
func (ca *testCA) issue(t *testing.T, usage x509.ExtKeyUsage, dnsNames []string, ips []net.IP) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "leaf"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		DNSNames:     dnsNames,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func (ca *testCA) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
}

func (ca *testCA) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return pool
}

func writeFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

// fakeAgent is the agent server at the far end of the tunnel. It requires
// Basic auth and serves a JSON endpoint and an SSE stream.
type fakeAgent struct {
	ln  *asyncListener
	srv *http.Server

	// gate, when armed, holds /api/session requests until release is closed.
	gate    atomic.Bool
	barrier chan struct{}
	release chan struct{}

	mu               sync.Mutex
	hits             map[string]int
	unauthorized     int
	lastAuth         string
	lastTargetHeader string
}

func newFakeAgent(t *testing.T) *fakeAgent {
	t.Helper()
	fa := &fakeAgent{
		ln:      listenAsync(),
		hits:    map[string]int{},
		barrier: make(chan struct{}, 8),
		release: make(chan struct{}),
	}
	fa.srv = &http.Server{Handler: fa, ReadHeaderTimeout: time.Minute}
	go func() { _ = fa.srv.Serve(fa.ln) }()
	t.Cleanup(func() { _ = fa.srv.Close() })
	return fa
}

func (fa *fakeAgent) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fa.mu.Lock()
	fa.hits[r.URL.Path]++
	fa.mu.Unlock()

	if r.URL.Path == "/redirect" {
		http.Redirect(w, r, "/api/session/t1", http.StatusFound)
		return
	}

	if got := r.Header.Get("Authorization"); got != testBasicAuth {
		fa.mu.Lock()
		fa.unauthorized++
		fa.mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	switch r.URL.Path {
	case "/api/session/t1":
		fa.mu.Lock()
		fa.lastAuth = r.Header.Get("Authorization")
		fa.lastTargetHeader = r.Header.Get("ate-target-actor")
		fa.mu.Unlock()
		fa.waitGate(r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"id":"t1"}}`))
	case "/api/event":
		fa.serveEvents(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (fa *fakeAgent) waitGate(r *http.Request) {
	if !fa.gate.Load() {
		return
	}
	select {
	case fa.barrier <- struct{}{}:
	case <-r.Context().Done():
		return
	default:
	}
	select {
	case <-fa.release:
	case <-r.Context().Done():
	}
}

func (fa *fakeAgent) serveEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for i := range 1000 {
		if r.Context().Err() != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: {\"seq\":%d}\n\n", i); err != nil {
			return
		}
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (fa *fakeAgent) hitsFor(path string) int {
	fa.mu.Lock()
	defer fa.mu.Unlock()
	return fa.hits[path]
}

// fakeRouter is a fake atenet CONNECT-TLS listener on an in-memory network:
// it checks the CONNECT contract, then hijacks and relays raw bytes to the
// fake agent server. Both hops use asyncListener: TLS over a synchronous pipe
// deadlocks whenever both ends write at once.
type fakeRouter struct {
	ln  *asyncListener
	ca  *testCA
	srv *http.Server

	agent      *fakeAgent
	wantTarget string

	rejectStatus int
	rejectBody   string

	mu         sync.Mutex
	connects   int
	violations []string
}

// newFakeRouter serves TLS with a certificate for example.com and 127.0.0.1.
// clientCAs, when non-nil, makes the router require a client certificate.
func newFakeRouter(t *testing.T, agent *fakeAgent, clientCAs *x509.CertPool) *fakeRouter {
	t.Helper()
	fr := &fakeRouter{ln: listenAsync(), ca: newTestCA(t), agent: agent, wantTarget: testAtespace + "/" + testActor}
	certPEM, keyPEM := fr.ca.issue(t, x509.ExtKeyUsageServerAuth, []string{"example.com"}, []net.IP{net.IPv4(127, 0, 0, 1)})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	tlsCfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if clientCAs != nil {
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		tlsCfg.ClientCAs = clientCAs
	}
	fr.srv = &http.Server{Handler: fr, ReadHeaderTimeout: time.Minute}
	go func() { _ = fr.srv.Serve(tls.NewListener(fr.ln, tlsCfg)) }()
	t.Cleanup(func() { _ = fr.srv.Close() })
	return fr
}

func (fr *fakeRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		fr.fail("non-CONNECT request %q reached the CONNECT listener", r.Method)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	fr.mu.Lock()
	fr.connects++
	fr.mu.Unlock()

	if fr.rejectStatus != 0 {
		w.WriteHeader(fr.rejectStatus)
		_, _ = w.Write([]byte(fr.rejectBody))
		return
	}

	if _, _, err := net.SplitHostPort(r.Host); err != nil {
		fr.fail("CONNECT authority %q has no port", r.Host)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if got := r.Header.Get("ate-target-actor"); got != fr.wantTarget {
		fr.fail("ate-target-actor header %q, want %q", got, fr.wantTarget)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if got := r.Header.Get("Authorization"); got != "" {
		fr.fail("CONNECT carried Authorization header %q", got)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	agent, err := fr.agent.ln.DialContext(context.Background(), "tcp", "agent")
	if err != nil {
		_ = conn.Close()
		return
	}
	if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		_ = conn.Close()
		_ = agent.Close()
		return
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		_ = agent.Close()
		return
	}
	relayTunnel(conn, rw.Reader, agent)
}

func (fr *fakeRouter) fail(format string, args ...any) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	fr.violations = append(fr.violations, fmt.Sprintf(format, args...))
}

func (fr *fakeRouter) contract() (connects int, violations []string) {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return fr.connects, fr.violations
}

// relayTunnel copies bytes both ways, closing both sides when either ends.
func relayTunnel(routerSide net.Conn, routerSideBuf io.Reader, agentSide net.Conn) {
	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			_ = routerSide.Close()
			_ = agentSide.Close()
		})
	}
	go func() { defer closeBoth(); _, _ = io.Copy(agentSide, routerSideBuf) }()
	go func() { defer closeBoth(); _, _ = io.Copy(routerSide, agentSide) }()
}

// trustCA trusts the router's CA through ATENET_ROUTER_CA_FILE.
func trustCA(t *testing.T, fr *fakeRouter) {
	t.Helper()
	t.Setenv(routerCAFileEnv, writeFile(t, "ca.pem", fr.ca.pem()))
}

func testRouterConfig() RouterConfig {
	return RouterConfig{
		ConnectEndpoint: testRouterAddr,
		Atespace:        testAtespace,
		Actor:           testActor,
		Password:        testPassword,
	}
}

// newTunnel starts a fake agent behind a fake router and returns a client for
// it.
func newTunnel(t *testing.T) (*fakeAgent, *fakeRouter, *http.Client) {
	t.Helper()
	agent := newFakeAgent(t)
	router := newFakeRouter(t, agent, nil)
	trustCA(t, router)
	hc := newTestClient(t, testRouterConfig(), router.ln)
	return agent, router, hc
}

// newTestClient builds the production client with its TCP dial swapped for
// the in-memory listener.
func newTestClient(t *testing.T, cfg RouterConfig, ln *asyncListener) *http.Client {
	t.Helper()
	d, err := newTunnelDialer(cfg)
	require.NoError(t, err)
	d.dialTCP = ln.DialContext
	hc := newActorHTTPClient(d)
	t.Cleanup(hc.CloseIdleConnections)
	return hc
}

func get(ctx context.Context, hc *http.Client, target string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	return hc.Do(req)
}

// getBody performs a GET and returns the status code and body.
func getBody(t *testing.T, hc *http.Client, target string) (int, string) {
	t.Helper()
	resp, err := get(t.Context(), hc, target)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

func TestNewActorHTTPClientValidation(t *testing.T) {
	garbageCA := writeFile(t, "garbage.pem", []byte("not a certificate\n"))

	tests := []struct {
		name    string
		cfg     RouterConfig
		env     map[string]string
		wantErr string
	}{
		{
			name:    "missing endpoint",
			cfg:     RouterConfig{Atespace: "a", Actor: "t"},
			wantErr: "want host:port",
		},
		{
			name:    "endpoint without port",
			cfg:     RouterConfig{ConnectEndpoint: "router.example", Atespace: "a", Actor: "t"},
			wantErr: "want host:port",
		},
		{
			name:    "missing atespace",
			cfg:     RouterConfig{ConnectEndpoint: "router.example:8444", Actor: "t"},
			wantErr: "missing atespace",
		},
		{
			name:    "missing actor",
			cfg:     RouterConfig{ConnectEndpoint: "router.example:8444", Atespace: "a"},
			wantErr: "missing actor",
		},
		{
			name:    "client key without client cert",
			cfg:     RouterConfig{ConnectEndpoint: "router.example:8444", Atespace: "a", Actor: "t"},
			env:     map[string]string{routerClientKeyFileEnv: "/tmp/unused.key"},
			wantErr: "is set without",
		},
		{
			name:    "unparseable CA file",
			cfg:     RouterConfig{ConnectEndpoint: "router.example:8444", Atespace: "a", Actor: "t"},
			env:     map[string]string{routerCAFileEnv: garbageCA},
			wantErr: "contains no valid certificates",
		},
		{
			name:    "client cert bundle without a key",
			cfg:     RouterConfig{ConnectEndpoint: "router.example:8444", Atespace: "a", Actor: "t", ClientCertFile: garbageCA},
			wantErr: "contains no CERTIFICATE block",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			_, err := NewActorHTTPClient(tt.cfg)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	t.Run("valid config constructs", func(t *testing.T) {
		hc, err := NewActorHTTPClient(RouterConfig{
			ConnectEndpoint: "router.example:8444",
			Atespace:        "a",
			Actor:           "t",
		})
		require.NoError(t, err)
		require.NotNil(t, hc)
	})
}

func TestActorHTTPClientTunnel(t *testing.T) {
	agent, router, hc := newTunnel(t)
	ctx := t.Context()

	status, body := getBody(t, hc, "/api/session/t1")
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"data":{"id":"t1"}}`, body)

	// Routing rides the CONNECT; inner requests carry only the credential.
	agent.mu.Lock()
	auth, targetHeader := agent.lastAuth, agent.lastTargetHeader
	agent.mu.Unlock()
	require.Equal(t, testBasicAuth, auth)
	require.Empty(t, targetHeader)

	status, body = getBody(t, hc, "http://"+syntheticHost+"/api/session/t1")
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"data":{"id":"t1"}}`, body)

	cfg := testRouterConfig()
	cfg.Password = "wrong"
	status, _ = getBody(t, newTestClient(t, cfg, router.ln), "/api/session/t1")
	require.Equal(t, http.StatusUnauthorized, status)

	// The SSE stream holds its connection for a whole turn while concurrent
	// polls each open their own tunnel.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	eventResp, err := get(streamCtx, hc, "/api/event")
	require.NoError(t, err)
	defer func() { _ = eventResp.Body.Close() }()
	require.Equal(t, http.StatusOK, eventResp.StatusCode)
	require.Equal(t, "text/event-stream", eventResp.Header.Get("Content-Type"))
	events := bufio.NewScanner(eventResp.Body)
	readEvent := func() string {
		for events.Scan() {
			if payload, ok := strings.CutPrefix(events.Text(), "data: "); ok {
				return payload
			}
		}
		require.NoError(t, events.Err())
		return ""
	}
	require.JSONEq(t, `{"seq":0}`, readEvent())

	const polls = 4
	agent.gate.Store(true)
	var wg sync.WaitGroup
	statuses := make([]int, polls)
	errs := make([]error, polls)
	for i := range polls {
		wg.Go(func() {
			r, err := get(ctx, hc, "/api/session/t1")
			if err != nil {
				errs[i] = err
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			statuses[i] = r.StatusCode
		})
	}
	for range polls {
		select {
		case <-agent.barrier:
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent polls did not all reach the agent in flight")
		}
	}
	close(agent.release)
	wg.Wait()
	agent.gate.Store(false)
	for i := range polls {
		require.NoError(t, errs[i])
		require.Equal(t, http.StatusOK, statuses[i])
	}

	require.JSONEq(t, `{"seq":1}`, readEvent())
	cancel()

	connects, violations := router.contract()
	require.GreaterOrEqual(t, connects, 1+polls)
	require.Empty(t, violations)
}

func TestActorHTTPClientServerNameOverride(t *testing.T) {
	agent := newFakeAgent(t)
	router := newFakeRouter(t, agent, nil)
	trustCA(t, router)
	// Dialed as 127.0.0.1 but verified against the certificate's DNS SAN.
	t.Setenv(routerServerNameEnv, "example.com")

	status, _ := getBody(t, newTestClient(t, testRouterConfig(), router.ln), "/api/session/t1")
	require.Equal(t, http.StatusOK, status)

	// A name the certificate does not carry fails verification.
	t.Setenv(routerServerNameEnv, "other.example")
	_, err := get(t.Context(), newTestClient(t, testRouterConfig(), router.ln), "/api/session/t1")
	require.ErrorContains(t, err, "TLS handshake")
}

// The router's certificate must chain to a trusted root; the client never
// falls back to an unverified connection.
func TestActorHTTPClientRefusesUntrustedRouter(t *testing.T) {
	agent := newFakeAgent(t)
	router := newFakeRouter(t, agent, nil)
	t.Setenv(routerCAFileEnv, writeFile(t, "other-ca.pem", newTestCA(t).pem()))

	_, err := get(t.Context(), newTestClient(t, testRouterConfig(), router.ln), "/api/session/t1")
	require.ErrorContains(t, err, "TLS handshake")
	connects, _ := router.contract()
	require.Zero(t, connects)
}

// A plaintext listener in the router's place is a handshake failure, not a
// downgrade.
func TestActorHTTPClientRefusesPlaintextRouter(t *testing.T) {
	agent := newFakeAgent(t)
	ln := listenAsync()
	srv := &http.Server{Handler: agent, ReadHeaderTimeout: time.Minute}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	_, err := get(t.Context(), newTestClient(t, testRouterConfig(), ln), "/api/session/t1")
	require.ErrorContains(t, err, "TLS handshake")
	require.Zero(t, agent.hitsFor("/api/session/t1"))
}

func TestActorHTTPClientClientCertificate(t *testing.T) {
	clientCA := newTestCA(t)
	certPEM, keyPEM := clientCA.issue(t, x509.ExtKeyUsageClientAuth, nil, nil)

	agent := newFakeAgent(t)
	router := newFakeRouter(t, agent, clientCA.pool())
	trustCA(t, router)

	t.Run("required", func(t *testing.T) {
		_, err := get(t.Context(), newTestClient(t, testRouterConfig(), router.ln), "/api/session/t1")
		require.Error(t, err)
		require.Zero(t, agent.hitsFor("/api/session/t1"))
	})

	t.Run("separate cert and key files", func(t *testing.T) {
		cfg := testRouterConfig()
		cfg.ClientCertFile = writeFile(t, "tls.crt", certPEM)
		cfg.ClientKeyFile = writeFile(t, "tls.key", keyPEM)
		status, _ := getBody(t, newTestClient(t, cfg, router.ln), "/api/session/t1")
		require.Equal(t, http.StatusOK, status)
	})

	t.Run("podCertificate bundle via env", func(t *testing.T) {
		// kubelet writes the key first, then the chain.
		bundle := append(append([]byte{}, keyPEM...), certPEM...)
		t.Setenv(routerClientCertFileEnv, writeFile(t, "credentialbundle.pem", bundle))
		status, _ := getBody(t, newTestClient(t, testRouterConfig(), router.ln), "/api/session/t1")
		require.Equal(t, http.StatusOK, status)
	})
}

func TestActorHTTPClientDoesNotFollowRedirects(t *testing.T) {
	agent, _, hc := newTunnel(t)

	resp, err := get(t.Context(), hc, "/redirect")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusFound, resp.StatusCode)
	require.Equal(t, "/api/session/t1", resp.Header.Get("Location"))
	require.Zero(t, agent.hitsFor("/api/session/t1"))
}

func TestActorHTTPClientDropsCrossHostRequests(t *testing.T) {
	agent, router, hc := newTunnel(t)

	for _, target := range []string{
		"http://evil.example/api/session/t1",
		"https://" + syntheticHost + "/api/session/t1",
	} {
		_, err := get(t.Context(), hc, target)
		require.ErrorContains(t, err, "does not match", target)
	}
	connects, _ := router.contract()
	require.Zero(t, connects)
	require.Zero(t, agent.hitsFor("/api/session/t1"))
}

func TestActorHTTPClientConnectRejection(t *testing.T) {
	_, router, hc := newTunnel(t)
	router.rejectStatus = http.StatusForbidden
	router.rejectBody = "gateway says no: " + strings.Repeat("x", 600) + "TRUNCATED_TAIL"

	_, err := get(t.Context(), hc, "/api/session/t1")
	require.ErrorContains(t, err, "403")
	require.ErrorContains(t, err, "gateway says no")
	require.NotContains(t, err.Error(), "TRUNCATED_TAIL")
}

// A router that completes the TLS handshake but never answers the CONNECT
// must not hold the request past its context.
func TestActorHTTPClientConnectHonoursContext(t *testing.T) {
	ca := newTestCA(t)
	certPEM, keyPEM := ca.issue(t, x509.ExtKeyUsageServerAuth, nil, []net.IP{net.IPv4(127, 0, 0, 1)})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	t.Setenv(routerCAFileEnv, writeFile(t, "ca.pem", ca.pem()))

	ln := listenAsync()
	t.Cleanup(func() { _ = ln.Close() })
	stalled := tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	go func() {
		for {
			conn, err := stalled.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
			// Read the CONNECT and never reply.
			go func() { _, _ = io.Copy(io.Discard, conn) }()
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = get(ctx, newTestClient(t, testRouterConfig(), ln), "/api/session/t1")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 5*time.Second)
}
