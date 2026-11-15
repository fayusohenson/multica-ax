package substrate

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	"github.com/stretchr/testify/require"
)

func clearRouterTLSEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{routerCAFileEnv, routerClientCertFileEnv, routerClientKeyFileEnv, routerServerNameEnv} {
		t.Setenv(k, "")
	}
}

func routerCfg(endpoint string) config.Config {
	cfg := config.Config{}
	cfg.Substrate.Atespace = "multica"
	cfg.Substrate.RouterEndpoint = endpoint
	return cfg
}

func writeFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

// Self-signed is fine: the server uses RequireAnyClientCert; only parseability matters.
func generateClientCert(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "atenet-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func caPEM(t *testing.T, srv *httptest.Server) []byte {
	t.Helper()
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
}

func TestNewActorHTTPClientTLSAcceptsCAAndKeyFirstBundle(t *testing.T) {
	clearRouterTLSEnv(t)
	var gotTarget string
	var gotClientCert bool
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTarget = r.Header.Get("ate-target-actor")
		gotClientCert = r.TLS != nil && len(r.TLS.PeerCertificates) > 0
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	srv.StartTLS()

	dir := t.TempDir()
	certPEM, keyPEM := generateClientCert(t)
	// Kubelet podCertificate projection order: PRIVATE KEY block first.
	bundle := append(append([]byte(nil), keyPEM...), certPEM...)
	t.Setenv(routerCAFileEnv, writeFile(t, dir, "ca.pem", caPEM(t, srv)))
	t.Setenv(routerClientCertFileEnv, writeFile(t, dir, "credential-bundle.pem", bundle))
	t.Setenv(routerServerNameEnv, "example.com")

	client, err := NewActorHTTPClient(routerCfg(srv.URL), "a1", "user", "pass")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, "/session/abc", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "multica/a1", gotTarget)
	require.True(t, gotClientCert, "router must receive the projected client certificate")
}

func TestNewActorHTTPClientTLSSeparateKeyFile(t *testing.T) {
	clearRouterTLSEnv(t)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	certPEM, keyPEM := generateClientCert(t)
	t.Setenv(routerCAFileEnv, writeFile(t, dir, "ca.pem", caPEM(t, srv)))
	t.Setenv(routerClientCertFileEnv, writeFile(t, dir, "tls.crt", certPEM))
	t.Setenv(routerClientKeyFileEnv, writeFile(t, dir, "tls.key", keyPEM))

	client, err := NewActorHTTPClient(routerCfg(srv.URL), "a1", "", "")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, "/", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestNewActorHTTPClientTLSMissingCAFailsVerification(t *testing.T) {
	clearRouterTLSEnv(t)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, err := NewActorHTTPClient(routerCfg(srv.URL), "a1", "", "")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, "/", nil)
	require.NoError(t, err)
	_, err = client.Do(req)
	require.Error(t, err, "an untrusted router CA must fail verification, never be skipped")
	require.Contains(t, err.Error(), "certificate")
}

func TestNewActorHTTPClientTLSErrors(t *testing.T) {
	clearRouterTLSEnv(t)
	dir := t.TempDir()
	certPEM, keyPEM := generateClientCert(t)
	certFile := writeFile(t, dir, "bundle.pem", append(keyPEM, certPEM...))
	caFile := writeFile(t, dir, "ca.pem", []byte("not a certificate"))

	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name:    "plaintext with CA",
			env:     map[string]string{routerCAFileEnv: "/tmp/ca.pem"},
			wantErr: "not https",
		},
		{
			name:    "plaintext with client cert",
			env:     map[string]string{routerClientCertFileEnv: certFile},
			wantErr: "not https",
		},
		{
			name:    "plaintext with server name",
			env:     map[string]string{routerServerNameEnv: "router.example"},
			wantErr: "not https",
		},
		{
			name:    "key without cert",
			env:     map[string]string{routerClientKeyFileEnv: "/tmp/key.pem"},
			wantErr: "without",
		},
		{
			name:    "missing CA file",
			env:     map[string]string{routerCAFileEnv: filepath.Join(dir, "absent.pem")},
			wantErr: routerCAFileEnv,
		},
		{
			name:    "CA file without certificates",
			env:     map[string]string{routerCAFileEnv: caFile},
			wantErr: "no valid certificates",
		},
		{
			name:    "missing cert file",
			env:     map[string]string{routerClientCertFileEnv: filepath.Join(dir, "absent.pem")},
			wantErr: routerClientCertFileEnv,
		},
		{
			name:    "unparseable client cert bundle",
			env:     map[string]string{routerClientCertFileEnv: writeFile(t, dir, "garbage.pem", []byte("not pem at all"))},
			wantErr: "no CERTIFICATE block",
		},
		{
			name:    "client cert bundle without key",
			env:     map[string]string{routerClientCertFileEnv: writeFile(t, dir, "cert-only.pem", certPEM)},
			wantErr: "no PRIVATE KEY block",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			endpoint := "https://router.example:8443"
			if tt.name == "plaintext with CA" || tt.name == "plaintext with client cert" || tt.name == "plaintext with server name" {
				endpoint = "http://router.example:8080"
			}
			_, err := NewActorHTTPClient(routerCfg(endpoint), "a1", "", "")
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestNewActorHTTPClientPlaintextNoAuthorizationWhenPassEmpty(t *testing.T) {
	clearRouterTLSEnv(t)
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, err := NewActorHTTPClient(routerCfg(srv.URL), "a1", "user", "")
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, "/", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	require.Empty(t, gotAuth)
}

func TestNewActorHTTPClientPlaintextRefusesBasicAuth(t *testing.T) {
	clearRouterTLSEnv(t)
	_, err := NewActorHTTPClient(routerCfg("http://router.example:8080"), "a1", "user", "pass")
	require.Error(t, err)
	require.Contains(t, err.Error(), "refusing to send basic auth")
}

func TestRouterTLSConfigDefaultServerName(t *testing.T) {
	clearRouterTLSEnv(t)
	cfg, err := routerTLSConfig(mustParseURL(t, "https://router.example:8443"))
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.Equal(t, "router.example", cfg.ServerName)
	require.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
	require.False(t, cfg.InsecureSkipVerify)
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return u
}

func TestBuildTLSConfigServerNameOverride(t *testing.T) {
	t.Setenv("SUBSTRATE_API_CA_FILE", "")

	cfg, err := buildTLSConfig("api.example:443", "")
	require.NoError(t, err)
	require.Equal(t, "api.example", cfg.ServerName)
	require.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
	require.NotNil(t, cfg.RootCAs)

	cfg, err = buildTLSConfig("127.0.0.1:1234", "api.ate-system.svc")
	require.NoError(t, err)
	require.Equal(t, "api.ate-system.svc", cfg.ServerName)
}

func TestNewActorHTTPClientMissingEndpoint(t *testing.T) {
	clearRouterTLSEnv(t)
	_, err := NewActorHTTPClient(routerCfg(""), "a1", "", "")
	require.Error(t, err)

	_, err = NewActorHTTPClient(routerCfg("router.example:8443"), "a1", "", "")
	require.ErrorContains(t, err, "scheme")
}
