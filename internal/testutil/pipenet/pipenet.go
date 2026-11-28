// Package pipenet is an in-memory net.Listener for tests that serve HTTP
// without binding a port.
package pipenet

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"sync"
)

// Listener hands out net.Pipe connections, so writes block until the peer reads.
type Listener struct {
	conns chan net.Conn
	once  sync.Once
	done  chan struct{}
}

// Listen returns a Listener reachable only through its DialContext.
func Listen() *Listener {
	return &Listener{conns: make(chan net.Conn), done: make(chan struct{})}
}

// Accept waits for the next DialContext.
func (l *Listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// Close makes pending and later Accept and DialContext calls fail with net.ErrClosed.
func (l *Listener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

// Addr is a placeholder; the listener has no network address.
func (l *Listener) Addr() net.Addr { return addr{} }

// DialContext connects to the listener; its signature matches net.Dialer's.
func (l *Listener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Serve serves handler on a new listener until the test ends and returns a
// client whose path-only requests reach it. wrap, when non-nil, decorates
// each request (for example with credentials).
func Serve(cleanup func(func()), handler http.Handler, wrap func(*http.Request)) *http.Client {
	l := Listen()
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(l) }()
	cleanup(func() { _ = srv.Close() })
	transport := &http.Transport{DialContext: l.DialContext}
	return &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL = (&url.URL{Scheme: "http", Host: "pipe"}).ResolveReference(r.URL)
		r.Host = "pipe"
		if wrap != nil {
			wrap(r)
		}
		return transport.RoundTrip(r)
	})}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type addr struct{}

func (addr) Network() string { return "pipe" }
func (addr) String() string  { return "pipe" }
