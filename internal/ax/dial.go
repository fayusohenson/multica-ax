package ax

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const inClusterSAPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"

// Server is how to reach the ax-server: its gRPC host:port Target, over TLS
// or plaintext (as ax-server serves it, unauthenticated behind its
// NetworkPolicy). CAFile adds TLS roots and TokenFile holds the bearer token,
// both for TLS only.
type Server struct {
	Target    string
	TLS       bool
	CAFile    string
	TokenFile string
}

// certPool is the system roots plus the PEM bundle in caFile, if set; name
// is the setting caFile came from, for errors.
func certPool(caFile, name string) (*x509.CertPool, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if caFile = strings.TrimSpace(caFile); caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("ax: read %s: %w", name, err)
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ax: %s %q contains no valid certificates", name, caFile)
		}
	}
	return roots, nil
}

// bearerTokenCreds returns per-RPC credentials reading the token from
// tokenFile, else the in-cluster ServiceAccount token, if present.
func bearerTokenCreds(tokenFile string) (credentials.PerRPCCredentials, bool) {
	tokenFile = strings.TrimSpace(tokenFile)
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

// dial returns a lazy gRPC connection to the ax-server. A bearer token is
// attached over TLS only.
func dial(server Server) (*grpc.ClientConn, error) {
	if server.Target == "" {
		return nil, errors.New("ax: missing server endpoint")
	}
	var dialOpts []grpc.DialOption
	if !server.TLS {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		roots, err := certPool(server.CAFile, "server CA file")
		if err != nil {
			return nil, err
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots})))
		if creds, ok := bearerTokenCreds(server.TokenFile); ok {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(creds))
		}
	}
	conn, err := grpc.NewClient(server.Target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("ax: dial server endpoint: %w", err)
	}
	return conn, nil
}

// NewClient dials server and returns a Client plus a func that closes the
// connection.
func NewClient(server Server) (Client, func(), error) {
	conn, err := dial(server)
	if err != nil {
		return nil, nil, err
	}
	return &gRPCClient{c: v1alpha1.NewAXClient(conn)}, func() { _ = conn.Close() }, nil
}
