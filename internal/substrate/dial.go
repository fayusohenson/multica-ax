package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"

	"google.golang.org/grpc/credentials"
)

// splitEndpoint parses the APIEndpoint into a lowercased scheme and a
// dial target (host:port). Defaults to "https" with target unchanged, except
// "grpc://" maps to plaintext grpc and "http://" to plaintext. A URL path
// (any "/" in the target) is rejected with a clear error: grpc.NewClient on a
// target like "api:8443/" fails with a cryptic resolver error instead.
func splitEndpoint(endpoint string) (scheme, target string, err error) {
	if schemePart, rest, found := strings.Cut(endpoint, "://"); found {
		scheme = strings.ToLower(schemePart)
		target = rest
		switch scheme {
		case "https", "http", "grpc":
		default:
			return "", "", fmt.Errorf("substrate: unsupported API endpoint scheme %q", scheme)
		}
	} else {
		// No scheme: assume TLS; target is the whole string (host:port).
		scheme, target = "https", endpoint
	}
	if strings.Contains(target, "/") {
		return "", "", fmt.Errorf("substrate: API endpoint %q must be a host:port without a URL path", endpoint)
	}
	return scheme, target, nil
}

// buildTLSConfig constructs a TLS config with system roots plus any custom CA
// bundle from SUBSTRATE_API_CA_FILE. serverNameOverride, when non-empty, wins
// over the host derived from target.
func buildTLSConfig(target, serverNameOverride string) (*tls.Config, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}

	if caFile := strings.TrimSpace(os.Getenv("SUBSTRATE_API_CA_FILE")); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("substrate: read SUBSTRATE_API_CA_FILE: %w", err)
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("substrate: SUBSTRATE_API_CA_FILE %q contains no valid certificates", caFile)
		}
	}

	serverName := target
	if h, _, err := net.SplitHostPort(target); err == nil {
		serverName = h
	}
	if serverNameOverride != "" {
		serverName = serverNameOverride
	}

	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: serverName,
	}, nil
}

// bearerTokenCreds derives a bearer token from SUBSTRATE_API_TOKEN_FILE or the
// in-cluster projected SA token path. It returns ok=false when neither is
// configured. The token is never logged.
func bearerTokenCreds() (credentials.PerRPCCredentials, bool) {
	tokenFile := strings.TrimSpace(os.Getenv("SUBSTRATE_API_TOKEN_FILE"))
	if tokenFile == "" {
		// In-cluster projected ServiceAccount token.
		const projected = "/var/run/secrets/kubernetes.io/serviceaccount/token"
		if _, err := os.Stat(projected); err == nil {
			tokenFile = projected
		} else {
			return nil, false
		}
	}
	return &fileBearerCreds{path: tokenFile}, true
}

type fileBearerCreds struct {
	path string
}

func (f *fileBearerCreds) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	b, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("substrate: read bearer token file: %w", err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return nil, fmt.Errorf("substrate: bearer token file %q is empty", f.path)
	}
	return map[string]string{"authorization": "Bearer " + token}, nil
}

func (f *fileBearerCreds) RequireTransportSecurity() bool { return true }

func envBool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func isLoopbackHost(target string) bool {
	host := target
	if h, _, err := net.SplitHostPort(target); err == nil {
		host = h
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	if ip != nil {
		return ip.IsLoopback()
	}
	return false
}
