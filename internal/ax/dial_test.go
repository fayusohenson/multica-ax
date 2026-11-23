package ax

import (
	"net"
	"strings"
	"testing"
)

func TestSplitEndpoint(t *testing.T) {
	tests := []struct {
		endpoint   string
		wantScheme string
		wantTarget string
		wantErr    bool
	}{
		{"ax.example:8080", "grpc", "ax.example:8080", false},
		{"https://ax.example:8080", "https", "ax.example:8080", false},
		{"HTTPS://ax.example:8080", "https", "ax.example:8080", false},
		{"http://ax.example:8080", "http", "ax.example:8080", false},
		{"grpc://ax.example:8080", "grpc", "ax.example:8080", false},
		{"ftp://ax.example:8080", "", "", true},
		{"ax.example:8080/", "", "", true},
		{"https://ax.example:8080/", "", "", true},
	}
	for _, tt := range tests {
		scheme, target, err := splitEndpoint(tt.endpoint)
		if tt.wantErr {
			if err == nil {
				t.Errorf("splitEndpoint(%q) = %q, %q, want error", tt.endpoint, scheme, target)
			}
			continue
		}
		if err != nil {
			t.Errorf("splitEndpoint(%q) failed: %v", tt.endpoint, err)
			continue
		}
		if scheme != tt.wantScheme || target != tt.wantTarget {
			t.Errorf("splitEndpoint(%q) = %q, %q, want %q, %q", tt.endpoint, scheme, target, tt.wantScheme, tt.wantTarget)
		}
	}
}

func TestDialRejectsBadEndpoints(t *testing.T) {
	if _, err := Dial(""); err == nil || !strings.Contains(err.Error(), "missing server endpoint") {
		t.Errorf("Dial(\"\") = %v, want missing-endpoint error", err)
	}
	if _, err := Dial("ax.example"); err == nil || !strings.Contains(err.Error(), "host:port") {
		t.Errorf("Dial without a port = %v, want host:port error", err)
	}
	for _, e := range []string{"ax.example:8080", "http://ax.example:8080", "https://ax.example:8080"} {
		if _, err := Dial(e); err != nil {
			t.Errorf("Dial(%q) failed: %v", e, err)
		}
	}
}

// The scheme picks the transport: https speaks TLS, a bare endpoint plaintext
// gRPC as ax-server serves it.
func TestDialTransportFollowsScheme(t *testing.T) {
	for _, tc := range []struct {
		scheme string
		want   byte
	}{{"https://", 0x16}, {"", 'P'}} { // a TLS record, or the HTTP/2 preface "PRI * HTTP/2.0"
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		first := make(chan byte, 1)
		go func() {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }()
			b := make([]byte, 1)
			if _, err := c.Read(b); err == nil {
				first <- b[0]
			}
		}()
		conn, err := Dial(tc.scheme + l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		conn.Connect()
		if b := <-first; b != tc.want {
			t.Errorf("Dial(%q...) first byte = %#x, want %#x", tc.scheme, b, tc.want)
		}
		_ = conn.Close()
		_ = l.Close()
	}
}
