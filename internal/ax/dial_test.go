package ax

import (
	"net"
	"strings"
	"testing"
)

func TestDialRequiresTarget(t *testing.T) {
	if _, err := dial(Server{}); err == nil || !strings.Contains(err.Error(), "missing server endpoint") {
		t.Errorf("dial(Server{}) = %v, want a missing endpoint error", err)
	}
}

// TLS speaks TLS, else plaintext gRPC as ax-server serves it.
func TestDialTransport(t *testing.T) {
	for _, tc := range []struct {
		tls  bool
		want byte
	}{{true, 0x16}, {false, 'P'}} { // a TLS record, or the HTTP/2 preface "PRI * HTTP/2.0"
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
		conn, err := dial(Server{Target: l.Addr().String(), TLS: tc.tls})
		if err != nil {
			t.Fatal(err)
		}
		conn.Connect()
		if b := <-first; b != tc.want {
			t.Errorf("dial(TLS %v) first byte = %#x, want %#x", tc.tls, b, tc.want)
		}
		_ = conn.Close()
		_ = l.Close()
	}
}
