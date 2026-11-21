package ax

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	apiCAFileEnv    = "AX_API_CA_FILE"
	apiTokenFileEnv = "AX_API_TOKEN_FILE"
	apiInsecureEnv  = "AX_API_INSECURE"
	inClusterSAPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
)

// splitEndpoint parses an endpoint into a lowercased scheme and a host:port
// target. No scheme means https. A URL path is rejected up front because
// grpc.NewClient reports it only as a cryptic resolver error.
func splitEndpoint(endpoint string) (scheme, target string, err error) {
	scheme, target = "https", endpoint
	if s, rest, found := strings.Cut(endpoint, "://"); found {
		scheme, target = strings.ToLower(s), rest
		switch scheme {
		case "https", "http", "grpc":
		default:
			return "", "", fmt.Errorf("ax: unsupported server endpoint scheme %q", scheme)
		}
	}
	if strings.Contains(target, "/") {
		return "", "", fmt.Errorf("ax: server endpoint %q must be a host:port without a URL path", endpoint)
	}
	return scheme, target, nil
}

// dialTLSConfig trusts the system roots plus the AX_API_CA_FILE bundle.
func dialTLSConfig() (*tls.Config, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if caFile := strings.TrimSpace(os.Getenv(apiCAFileEnv)); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("ax: read %s: %w", apiCAFileEnv, err)
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ax: %s %q contains no valid certificates", apiCAFileEnv, caFile)
		}
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}, nil
}

// bearerTokenCreds returns per-RPC credentials reading the token from
// AX_API_TOKEN_FILE, else the in-cluster ServiceAccount token, if present.
func bearerTokenCreds() (credentials.PerRPCCredentials, bool) {
	tokenFile := strings.TrimSpace(os.Getenv(apiTokenFileEnv))
	if tokenFile == "" {
		if _, err := os.Stat(inClusterSAPath); err != nil {
			return nil, false
		}
		tokenFile = inClusterSAPath
	}
	return fileBearerCreds(tokenFile), true
}

// fileBearerCreds re-reads the token file on every RPC so rotated tokens are
// picked up.
type fileBearerCreds string

func (f fileBearerCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	b, err := os.ReadFile(string(f))
	if err != nil {
		return nil, fmt.Errorf("ax: read bearer token file: %w", err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return nil, fmt.Errorf("ax: bearer token file %q is empty", string(f))
	}
	return map[string]string{"authorization": "Bearer " + token}, nil
}

func (fileBearerCreds) RequireTransportSecurity() bool { return true }

func envBool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func hostOf(target string) string {
	if h, _, err := net.SplitHostPort(target); err == nil {
		return h
	}
	return target
}

func isLoopbackTarget(target string) bool {
	host := hostOf(target)
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Dial returns a lazy gRPC connection to the ax-server. The endpoint is
// "host:port" or "https://host:port" (TLS), or "grpc://host:port" or
// "http://host:port" (plaintext, loopback only unless AX_API_INSECURE=true).
// A bearer token is attached over TLS only.
func Dial(endpoint string) (*grpc.ClientConn, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("ax: missing server endpoint")
	}
	scheme, target, err := splitEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if _, _, err := net.SplitHostPort(target); err != nil {
		return nil, fmt.Errorf("ax: server endpoint %q must be a host:port: %w", endpoint, err)
	}

	plaintext := scheme != "https"
	allowInsecure := envBool(apiInsecureEnv)
	if plaintext && !allowInsecure && !isLoopbackTarget(target) {
		return nil, fmt.Errorf("ax: insecure server endpoint %q requires loopback or %s=true", target, apiInsecureEnv)
	}

	var dialOpts []grpc.DialOption
	if plaintext {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		tlsCfg, err := dialTLSConfig()
		if err != nil {
			return nil, err
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
		if creds, ok := bearerTokenCreds(); ok {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(creds))
		}
	}
	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("ax: dial server endpoint: %w", err)
	}
	return conn, nil
}

// NewClient dials endpoint and returns a Client plus a func that closes the
// connection.
func NewClient(endpoint string) (Client, func(), error) {
	conn, err := Dial(endpoint)
	if err != nil {
		return nil, nil, err
	}
	return &gRPCClient{c: v1alpha1.NewAXClient(conn)}, func() { _ = conn.Close() }, nil
}
