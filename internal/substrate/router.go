package substrate

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/fayusohenson/multica-substrate/internal/config"
)

// Router TLS environment variables. Only valid for an https RouterEndpoint; configuring any of them for plaintext is an error.
const (
	routerCAFileEnv         = "SUBSTRATE_ROUTER_CA_FILE"
	routerClientCertFileEnv = "SUBSTRATE_ROUTER_CLIENT_CERT_FILE"
	routerClientKeyFileEnv  = "SUBSTRATE_ROUTER_CLIENT_KEY_FILE"
	routerServerNameEnv     = "SUBSTRATE_ROUTER_SERVER_NAME"
)

// NewActorHTTPClient returns an *http.Client targeting one actor through
// atenet-router (cfg.Substrate.RouterEndpoint). Every request carries the
// `ate-target-actor: <atespace>/<actorName>` header and, when basicAuthPass is
// non-empty, `Authorization: Basic <user:pass>`. Timeout is left unset to allow
// long-lived (SSE) connections through the router. Redirects are NOT followed:
// CheckRedirect returns http.ErrUseLastResponse so Basic auth and
// ate-target-actor are never replayed to another host.
//
// When the router endpoint is https, the client trusts system roots plus
// SUBSTRATE_ROUTER_CA_FILE (when set), presents the client certificate from
// SUBSTRATE_ROUTER_CLIENT_CERT_FILE (a key-first PEM credential bundle, or a
// certificate PEM plus SUBSTRATE_ROUTER_CLIENT_KEY_FILE), and verifies the
// server against SUBSTRATE_ROUTER_SERVER_NAME (default: the endpoint host).
// Missing or unparseable files are hard errors; TLS is never downgraded.
func NewActorHTTPClient(cfg config.Config, actorName, basicAuthUser, basicAuthPass string) (*http.Client, error) {
	target := cfg.Substrate.Atespace + "/" + actorName
	base := strings.TrimRight(cfg.Substrate.RouterEndpoint, "/")
	if base == "" {
		return nil, errors.New("substrate: missing router endpoint")
	}

	baseURL, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("substrate: parse router endpoint: %w", err)
	}
	if baseURL.Scheme == "" {
		return nil, errors.New("substrate: router endpoint must include a scheme")
	}
	if baseURL.Scheme != "http" && baseURL.Scheme != "https" {
		return nil, fmt.Errorf("substrate: router endpoint %q must use the http or https scheme", cfg.Substrate.RouterEndpoint)
	}
	// Basic auth is a credential: never send it over plaintext. An operator who
	// really needs a plaintext router must terminate TLS in front of it.
	if baseURL.Scheme == "http" && basicAuthPass != "" {
		return nil, fmt.Errorf("substrate: refusing to send basic auth to plaintext router endpoint %q; use https", cfg.Substrate.RouterEndpoint)
	}

	tlsCfg, err := routerTLSConfig(baseURL)
	if err != nil {
		return nil, err
	}

	// Clone the default transport so the TLS configuration is per-client and the
	// process-wide http.DefaultTransport is left untouched.
	baseTransport := http.DefaultTransport.(*http.Transport).Clone()
	if tlsCfg != nil {
		baseTransport.TLSClientConfig = tlsCfg
	}

	transport := &actorTransport{
		base:     baseTransport,
		target:   target,
		baseURL:  baseURL,
		authUser: basicAuthUser,
		authPass: basicAuthPass,
	}
	return &http.Client{
		Transport:     transport,
		Timeout:       0, // SSE: no timeout
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// routerTLSConfig builds the TLS client configuration for the router, or nil
// for a plaintext endpoint with no TLS inputs. It never sets
// InsecureSkipVerify.
func routerTLSConfig(endpoint *url.URL) (*tls.Config, error) {
	caFile := strings.TrimSpace(os.Getenv(routerCAFileEnv))
	certFile := strings.TrimSpace(os.Getenv(routerClientCertFileEnv))
	keyFile := strings.TrimSpace(os.Getenv(routerClientKeyFileEnv))
	serverName := strings.TrimSpace(os.Getenv(routerServerNameEnv))

	if endpoint.Scheme != "https" {
		if caFile != "" || certFile != "" || keyFile != "" || serverName != "" {
			return nil, fmt.Errorf("substrate: router TLS is configured but router endpoint %q is not https", endpoint.Redacted())
		}
		return nil, nil
	}
	if keyFile != "" && certFile == "" {
		return nil, fmt.Errorf("substrate: %s is set without %s", routerClientKeyFileEnv, routerClientCertFileEnv)
	}

	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("substrate: read %s: %w", routerCAFileEnv, err)
		}
		if !roots.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("substrate: %s %q contains no valid certificates", routerCAFileEnv, caFile)
		}
	}

	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: endpoint.Hostname(),
	}
	if serverName != "" {
		cfg.ServerName = serverName
	}

	if certFile != "" {
		cert, err := loadRouterClientCert(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{cert}
	}

	return cfg, nil
}

// loadRouterClientCert loads a client certificate. Without keyFile, certFile is
// expected to be a credential bundle in kubelet podCertificate projection order
// (PRIVATE KEY block followed by CERTIFICATE blocks); the blocks are reordered
// for tls.X509KeyPair. With keyFile, certFile carries the certificate chain and
// keyFile the private key.
func loadRouterClientCert(certFile, keyFile string) (tls.Certificate, error) {
	certPEM, err := os.ReadFile(certFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("substrate: read %s: %w", routerClientCertFileEnv, err)
	}

	if keyFile != "" {
		keyPEM, err := os.ReadFile(keyFile)
		if err != nil {
			return tls.Certificate{}, fmt.Errorf("substrate: read %s: %w", routerClientKeyFileEnv, err)
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return tls.Certificate{}, fmt.Errorf("substrate: parse router client certificate: %w", err)
		}
		return cert, nil
	}

	var certs, key []byte
	for {
		var block *pem.Block
		block, certPEM = pem.Decode(certPEM)
		if block == nil {
			break
		}
		switch {
		case strings.Contains(block.Type, "PRIVATE KEY"):
			if key == nil {
				key = pem.EncodeToMemory(block)
			}
		case block.Type == "CERTIFICATE":
			certs = append(certs, pem.EncodeToMemory(block)...)
		}
	}
	if len(certs) == 0 {
		return tls.Certificate{}, fmt.Errorf("substrate: %s %q contains no CERTIFICATE block", routerClientCertFileEnv, certFile)
	}
	if key == nil {
		return tls.Certificate{}, fmt.Errorf("substrate: %s %q contains no PRIVATE KEY block (or set %s)", routerClientCertFileEnv, certFile, routerClientKeyFileEnv)
	}
	cert, err := tls.X509KeyPair(certs, key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("substrate: parse router client certificate: %w", err)
	}
	return cert, nil
}

// actorTransport injects router headers on every request and resolves relative
// request URLs (e.g. "/session/...") against cfg.Substrate.RouterEndpoint, so
// callers can construct requests with path-only URLs.
type actorTransport struct {
	base   http.RoundTripper
	target string
	// baseURL is the parsed router endpoint; relative request URLs resolve
	// against it and scheme/host must match it.
	baseURL  *url.URL
	authUser string
	authPass string
}

func (t *actorTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Clone the request so header/origin mutation does not affect the caller.
	r := req.Clone(req.Context())

	u := r.URL
	if u.Scheme == "" && u.Host == "" {
		resolved := resolveRouterURL(t.baseURL, u)
		r.URL = resolved
		u = resolved
	}

	// Defense-in-depth: only requests addressed to the router endpoint's own
	// scheme/host may leave this transport — the router credentials below
	// must never be replayed to a different host. Redirects are already
	// refused by the client's CheckRedirect; this also pins any
	// absolute-URL request a caller constructs. The request is dropped here,
	// never sent.
	if u.Scheme != t.baseURL.Scheme || u.Host != t.baseURL.Host {
		return nil, fmt.Errorf("substrate: request target does not match the router endpoint host %q", t.baseURL.Host)
	}

	r.Header.Set("ate-target-actor", t.target)
	if t.authPass != "" {
		r.Header.Set("Authorization", "Basic "+basicAuth(t.authUser, t.authPass))
	}
	return t.base.RoundTrip(r)
}

// resolveRouterURL joins a base URL and a relative reference, preserving the
// base's scheme/host and the reference's path/query.
func resolveRouterURL(base, ref *url.URL) *url.URL {
	out := *base
	out.Path = singleJoiningSlash(base.Path, ref.Path)
	if ref.RawQuery != "" {
		out.RawQuery = ref.RawQuery
	}
	return &out
}

func singleJoiningSlash(a, b string) string {
	aslash := strings.HasSuffix(a, "/")
	bslash := strings.HasPrefix(b, "/")
	switch {
	case aslash && bslash:
		return a + b[1:]
	case !aslash && !bslash:
		return a + "/" + b
	}
	return a + b
}

// basicAuth encodes user:pass per RFC 7617.
func basicAuth(user, pass string) string {
	return base64.StdEncoding.EncodeToString([]byte(strings.Join([]string{user, pass}, ":")))
}
