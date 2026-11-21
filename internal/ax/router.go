package ax

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	routerCAFileEnv         = "ATENET_ROUTER_CA_FILE"
	routerClientCertFileEnv = "ATENET_ROUTER_CLIENT_CERT_FILE"
	routerClientKeyFileEnv  = "ATENET_ROUTER_CLIENT_KEY_FILE"
	routerServerNameEnv     = "ATENET_ROUTER_SERVER_NAME"
)

const (
	// DefaultRouterConnectPort is the atenet router's CONNECT-TLS listener port.
	DefaultRouterConnectPort = 8444

	// defaultAgentServerPort is the actor-side port the agent server listens
	// on. atenet ingress only forwards to port 80, which the runner owns, so
	// the agent server is reachable only through the CONNECT tunnel.
	defaultAgentServerPort = 4096

	// routerTargetHeader selects the tunnel's actor as <atespace>/<actor>.
	routerTargetHeader = "ate-target-actor"

	// syntheticHost is the never-dialed host inner requests address. Pinning
	// requests to it keeps the Basic credential off any other host.
	syntheticHost = "agent-server"

	// basicAuthUser is the Basic auth username; agent servers check only the
	// password.
	basicAuthUser = "multica"

	maxErrorBody = 512

	// routerConnectTimeout bounds tunnel setup only; an established tunnel has
	// no deadline because the SSE stream holds it for a whole turn.
	routerConnectTimeout = 30 * time.Second
)

// RouterConfig describes a CONNECT-tunnel dial to one actor's agent server.
type RouterConfig struct {
	// ConnectEndpoint is the router's CONNECT-TLS listener as host:port.
	ConnectEndpoint string

	// Atespace and Actor name the tunnel target; AX names a task's actor
	// after the task.
	Atespace string
	Actor    string

	// Password is sent as Basic auth on the tunneled requests only, never on
	// the CONNECT. Empty sends no Authorization header.
	Password string

	// Router TLS inputs. An empty field falls back to the matching
	// ATENET_ROUTER_* environment variable.
	CAFile         string
	ClientCertFile string
	ClientKeyFile  string
	ServerName     string
}

// NewActorHTTPClient returns an *http.Client that reaches one actor's agent
// server through the atenet router's CONNECT-TLS listener, one tunnel per
// connection. Path-only request URLs resolve against a synthetic host, and
// requests to any other host are refused, as are redirects, so the Basic
// credential is never replayed elsewhere. There is no client timeout, to
// allow long-lived SSE streams. Bad TLS inputs fail here rather than on the
// first request.
func NewActorHTTPClient(cfg RouterConfig) (*http.Client, error) {
	d, err := newTunnelDialer(cfg)
	if err != nil {
		return nil, err
	}
	return newActorHTTPClient(d), nil
}

func newActorHTTPClient(d *tunnelDialer) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ForceAttemptHTTP2 = false
	transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) { return d.dial(ctx) }
	return &http.Client{
		Transport:     &routerTransport{base: transport, password: d.password},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// tunnelDialer opens CONNECT tunnels through the router, one per dial.
type tunnelDialer struct {
	router   string
	actor    string
	port     int
	target   string
	password string
	tlsCfg   *tls.Config

	// dialTCP opens the raw connection to the router; tests swap it for an
	// in-memory listener.
	dialTCP func(ctx context.Context, network, addr string) (net.Conn, error)
}

func newTunnelDialer(cfg RouterConfig) (*tunnelDialer, error) {
	endpoint := strings.TrimSpace(cfg.ConnectEndpoint)
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return nil, fmt.Errorf("ax: parse router CONNECT endpoint %q: want host:port: %w", cfg.ConnectEndpoint, err)
	}

	atespace := strings.TrimSpace(cfg.Atespace)
	if atespace == "" {
		return nil, errors.New("ax: missing atespace")
	}
	actor := strings.TrimSpace(cfg.Actor)
	if actor == "" {
		return nil, errors.New("ax: missing actor")
	}
	tlsCfg, err := routerTLSConfig(host, cfg)
	if err != nil {
		return nil, err
	}
	return &tunnelDialer{
		router:   endpoint,
		actor:    actor,
		port:     defaultAgentServerPort,
		target:   atespace + "/" + actor,
		password: cfg.Password,
		tlsCfg:   tlsCfg,
		dialTCP:  (&net.Dialer{Timeout: routerConnectTimeout, KeepAlive: routerConnectTimeout}).DialContext,
	}, nil
}

// dial TLS-dials the router, sends CONNECT, and returns the raw tunnel to the
// actor port. The caller speaks plain HTTP/1.1 over it. Tunnel setup is
// bounded by ctx and routerConnectTimeout; the established tunnel has no
// deadline.
func (d *tunnelDialer) dial(ctx context.Context) (net.Conn, error) {
	raw, err := d.dialTCP(ctx, "tcp", d.router)
	if err != nil {
		return nil, fmt.Errorf("ax: dial router %q: %w", d.router, err)
	}
	conn := tls.Client(raw, d.tlsCfg)
	_ = conn.SetDeadline(time.Now().Add(routerConnectTimeout))
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	tunnel, err := d.connect(conn)
	if !stop() {
		// ctx ended during setup; the conn is closed and unusable.
		if tunnel != nil {
			_ = tunnel.Close()
		}
		return nil, ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return tunnel, nil
}

// connect completes the TLS handshake and the CONNECT exchange on conn.
func (d *tunnelDialer) connect(conn *tls.Conn) (net.Conn, error) {
	if err := conn.Handshake(); err != nil {
		return nil, fmt.Errorf("ax: router TLS handshake: %w", err)
	}

	// The router rejects an authority without a port and ignores its host,
	// which carries the actor name only for readable logs.
	authority := net.JoinHostPort(d.actor, strconv.Itoa(d.port))
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Host: authority},
		Host:   authority,
		Header: http.Header{},
	}
	req.Header.Set(routerTargetHeader, d.target)
	if err := req.Write(conn); err != nil {
		return nil, fmt.Errorf("ax: write CONNECT: %w", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return nil, fmt.Errorf("ax: read CONNECT response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("ax: CONNECT rejected: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	// A 2xx CONNECT body is the raw tunnel stream, and the bufio.Reader may
	// already hold tunnel bytes, so reads must go through resp.Body.
	return &bufferedConn{Conn: conn, r: resp.Body}, nil
}

type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (c *bufferedConn) Read(b []byte) (int, error) { return c.r.Read(b) }

// routerTransport resolves path-only URLs against the synthetic host, refuses
// any other host, and adds the Basic credential.
type routerTransport struct {
	base     *http.Transport
	password string
}

func (t *routerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	if r.URL.Scheme == "" && r.URL.Host == "" {
		r.URL = &url.URL{
			Scheme:   "http",
			Host:     syntheticHost,
			Path:     "/" + strings.TrimPrefix(r.URL.Path, "/"),
			RawQuery: r.URL.RawQuery,
		}
	}
	if r.URL.Scheme != "http" || r.URL.Host != syntheticHost {
		return nil, fmt.Errorf("ax: request target %q does not match the tunneled agent-server host %q", r.URL.Host, syntheticHost)
	}
	if t.password != "" {
		r.SetBasicAuth(basicAuthUser, t.password)
	}
	return t.base.RoundTrip(r)
}

// routerTLSConfig builds the CONNECT-TLS client config from cfg, falling back
// to the ATENET_ROUTER_* environment per field.
func routerTLSConfig(endpointHost string, cfg RouterConfig) (*tls.Config, error) {
	fieldOrEnv := func(field, env string) string {
		return cmp.Or(strings.TrimSpace(field), strings.TrimSpace(os.Getenv(env)))
	}
	caFile := fieldOrEnv(cfg.CAFile, routerCAFileEnv)
	certFile := fieldOrEnv(cfg.ClientCertFile, routerClientCertFileEnv)
	keyFile := fieldOrEnv(cfg.ClientKeyFile, routerClientKeyFileEnv)
	serverName := fieldOrEnv(cfg.ServerName, routerServerNameEnv)

	if keyFile != "" && certFile == "" {
		return nil, fmt.Errorf("ax: %s is set without %s", routerClientKeyFileEnv, routerClientCertFileEnv)
	}

	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("ax: read %s: %w", routerCAFileEnv, err)
		}
		if !roots.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("ax: %s %q contains no valid certificates", routerCAFileEnv, caFile)
		}
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: cmp.Or(serverName, endpointHost),
	}
	if certFile != "" {
		cert, err := loadRouterClientCert(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

// loadRouterClientCert loads a client certificate. Without keyFile, certFile
// is a kubelet podCertificate bundle (PRIVATE KEY block first, then
// CERTIFICATE blocks), which tls.X509KeyPair cannot read as-is.
func loadRouterClientCert(certFile, keyFile string) (tls.Certificate, error) {
	certPEM, err := os.ReadFile(certFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("ax: read %s: %w", routerClientCertFileEnv, err)
	}

	var keyPEM []byte
	if keyFile != "" {
		keyPEM, err = os.ReadFile(keyFile)
		if err != nil {
			return tls.Certificate{}, fmt.Errorf("ax: read %s: %w", routerClientKeyFileEnv, err)
		}
	} else {
		certPEM, keyPEM = splitCredentialBundle(certPEM)
		if len(certPEM) == 0 {
			return tls.Certificate{}, fmt.Errorf("ax: %s %q contains no CERTIFICATE block", routerClientCertFileEnv, certFile)
		}
		if keyPEM == nil {
			return tls.Certificate{}, fmt.Errorf("ax: %s %q contains no PRIVATE KEY block (or set %s)", routerClientCertFileEnv, certFile, routerClientKeyFileEnv)
		}
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("ax: parse router client certificate: %w", err)
	}
	return cert, nil
}

// splitCredentialBundle separates a PEM bundle into its certificate blocks and
// its first private key block.
func splitCredentialBundle(bundle []byte) (certs, key []byte) {
	for {
		var block *pem.Block
		block, bundle = pem.Decode(bundle)
		if block == nil {
			return certs, key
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
}
