package ax

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// asyncListener is an in-memory net.Listener whose connections buffer writes.
// net.Pipe writes block until the peer reads, which deadlocks TLS: a failed
// handshake has both sides writing (alert and flight) and nobody reading.
type asyncListener struct {
	conns chan net.Conn
	once  sync.Once
	done  chan struct{}
}

func listenAsync() *asyncListener {
	return &asyncListener{conns: make(chan net.Conn), done: make(chan struct{})}
}

func (l *asyncListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *asyncListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *asyncListener) Addr() net.Addr { return pipeAddr{} }

// DialContext connects to the listener; its signature matches net.Dialer's.
func (l *asyncListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := asyncPipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// asyncPipe returns two connected conns whose writes never block.
func asyncPipe() (net.Conn, net.Conn) {
	a, b := newHalf(), newHalf()
	return &asyncConn{r: a, w: b, changed: make(chan struct{})}, &asyncConn{r: b, w: a, changed: make(chan struct{})}
}

// half is one direction of an asyncPipe: an unbounded buffer with a wake-up
// channel replaced on every write and close.
type half struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	closed bool
	wake   chan struct{}
}

func newHalf() *half { return &half{wake: make(chan struct{})} }

func (h *half) signal() {
	close(h.wake)
	h.wake = make(chan struct{})
}

func (h *half) write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0, io.ErrClosedPipe
	}
	n, _ := h.buf.Write(p)
	h.signal()
	return n, nil
}

// poll reads buffered data or reports EOF. With nothing to report it returns
// the channel the next write or close will close.
func (h *half) poll(p []byte) (n int, wake <-chan struct{}, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.buf.Len() > 0 {
		n, _ = h.buf.Read(p)
		return n, nil, nil
	}
	if h.closed {
		return 0, nil, io.EOF
	}
	return 0, h.wake, nil
}

func (h *half) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.closed {
		h.closed = true
		h.signal()
	}
}

type asyncConn struct {
	r, w *half

	mu       sync.Mutex
	deadline <-chan time.Time
	timer    *time.Timer
	// changed is closed and replaced by SetReadDeadline so a pending Read
	// re-evaluates its deadline, as net.Conn requires (http.Server's Hijack
	// aborts its background read that way).
	changed chan struct{}
}

func (c *asyncConn) Read(p []byte) (int, error) {
	for {
		n, wake, err := c.r.poll(p)
		if wake == nil {
			return n, err
		}
		c.mu.Lock()
		deadline, changed := c.deadline, c.changed
		c.mu.Unlock()
		select {
		case <-wake:
		case <-changed:
		case <-deadline:
			return 0, os.ErrDeadlineExceeded
		}
	}
}

func (c *asyncConn) Write(p []byte) (int, error) { return c.w.write(p) }

func (c *asyncConn) Close() error {
	c.w.close()
	c.r.close()
	return nil
}

func (c *asyncConn) LocalAddr() net.Addr  { return pipeAddr{} }
func (c *asyncConn) RemoteAddr() net.Addr { return pipeAddr{} }

// SetDeadline bounds reads; writes never block so their deadline is moot.
func (c *asyncConn) SetDeadline(t time.Time) error { return c.SetReadDeadline(t) }

func (c *asyncConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.deadline = nil
	if !t.IsZero() {
		c.timer = time.NewTimer(time.Until(t))
		c.deadline = c.timer.C
	}
	if c.changed != nil {
		close(c.changed)
	}
	c.changed = make(chan struct{})
	return nil
}

func (*asyncConn) SetWriteDeadline(time.Time) error { return nil }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }
