package multicaclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// Wake-socket timing; package vars so tests can shrink them.
var (
	// wakePollInterval is the claim poll interval while the wake socket is up.
	wakePollInterval = 30 * time.Second
	wakeBackoff      = time.Second
	wakeMaxBackoff   = 30 * time.Second
	// wakeStableAfter is how long a connection must stay up to reset the
	// reconnect backoff.
	wakeStableAfter = 10 * time.Second
)

const (
	// wakeReadTimeout exceeds the server's 54s ping interval.
	wakeReadTimeout  = 60 * time.Second
	wakeWriteTimeout = 10 * time.Second
	maxWakeFrame     = 1 << 20
)

// WakeHooks receive the wake socket's hints; nil funcs are no-ops.
type WakeHooks struct {
	SupplementAvailable func(taskID string)
	RuntimeGone         func(runtimeID string)
}

type wakeFrame struct {
	Type    string `json:"type"`
	Payload struct {
		TaskID      string `json:"task_id"`
		RuntimeID   string `json:"runtime_id"`
		RuntimeGone bool   `json:"runtime_gone"`
	} `json:"payload"`
}

func newWakeDialer() *websocket.Dialer {
	return &websocket.Dialer{HandshakeTimeout: 10 * time.Second, Proxy: http.ProxyFromEnvironment}
}

func (c *client) WakeLoop(ctx context.Context, hooks WakeHooks) error {
	if len(c.runtimes) == 0 {
		return errors.New("multica: not registered")
	}
	backoff, lost, unsupported := wakeBackoff, false, false
	for {
		connected, err := c.listenWake(ctx, hooks)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch apiStatus(err) {
		case http.StatusUnauthorized, http.StatusForbidden:
			return err
		case http.StatusNotFound:
			// An upgraded server may offer it later.
			if !unsupported {
				slog.Info("multica server does not offer the wake socket; claims use polling")
				unsupported = true
			}
			if !sleepCtx(ctx, wakeMaxBackoff) {
				return ctx.Err()
			}
			continue
		}
		if !connected.IsZero() {
			lost, unsupported = false, false
			if time.Since(connected) >= wakeStableAfter {
				backoff = wakeBackoff
			}
		}
		if !lost {
			slog.Warn("multica wake socket unavailable; claims fall back to polling", "error", err)
			lost = true
		} else {
			slog.Debug("multica wake socket reconnect failed", "error", err)
		}
		if !sleepCtx(ctx, backoff/2+rand.N(backoff/2+1)) {
			return ctx.Err()
		}
		backoff = min(backoff*2, wakeMaxBackoff)
	}
}

// listenWake holds one connection until it drops and returns when it was
// established, zero if the dial failed.
func (c *client) listenWake(ctx context.Context, hooks WakeHooks) (time.Time, error) {
	conn, err := c.dialWake(ctx)
	if err != nil {
		return time.Time{}, err
	}
	connected := time.Now()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	defer func() { _ = conn.Close() }()

	c.wakeUp.Store(true)
	defer func() {
		c.wakeUp.Store(false)
		// Poll at once: a hint may have been missed, and the interval shrinks.
		c.signalWake()
	}()
	slog.Info("multica wake socket connected")

	conn.SetReadLimit(maxWakeFrame)
	// The default ping handler does not extend the read deadline.
	conn.SetPingHandler(func(data string) error {
		_ = conn.SetReadDeadline(time.Now().Add(wakeReadTimeout))
		err := conn.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(wakeWriteTimeout))
		if errors.Is(err, websocket.ErrCloseSent) {
			return nil
		}
		return err
	})
	for {
		_ = conn.SetReadDeadline(time.Now().Add(wakeReadTimeout))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return connected, fmt.Errorf("multica: wake socket read failed: %w", err)
		}
		var f wakeFrame
		if json.Unmarshal(data, &f) != nil {
			continue
		}
		switch f.Type {
		case "daemon:task_available":
			c.signalWake()
		case "daemon:task_supplement_available":
			if hooks.SupplementAvailable != nil && f.Payload.TaskID != "" {
				hooks.SupplementAvailable(f.Payload.TaskID)
			}
		case "daemon:heartbeat_ack":
			if hooks.RuntimeGone != nil && f.Payload.RuntimeGone {
				hooks.RuntimeGone(f.Payload.RuntimeID)
			}
		}
	}
}

func (c *client) dialWake(ctx context.Context) (*websocket.Conn, error) {
	u, err := url.Parse(c.base + "/api/daemon/ws")
	if err != nil {
		return nil, errors.New("multica: build wake socket url failed")
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return nil, errors.New("multica: unsupported server url scheme")
	}
	u.RawQuery = url.Values{"runtime_ids": {strings.Join(c.runtimeIDs(), ",")}}.Encode()
	h := http.Header{}
	h.Set("Authorization", "Bearer "+c.token)
	h.Set("X-Client-Capabilities", clientCapabilities)
	if c.wsID != "" {
		h.Set("X-Workspace-ID", c.wsID)
	}
	conn, resp, err := c.wsDialer.DialContext(ctx, u.String(), h)
	if resp != nil {
		drainClose(resp.Body)
	}
	switch {
	case err == nil:
		return conn, nil
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case resp != nil:
		return nil, &APIError{Status: resp.StatusCode, Method: http.MethodGet, Path: "/api/daemon/ws"}
	}
	// Dial errors name the host, never the path or query.
	return nil, fmt.Errorf("multica: wake socket dial failed: %w", err)
}

// signalWake makes a waiting ClaimLoop poll now.
func (c *client) signalWake() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// waitPoll waits d between claim polls, or less once a wake hint arrives. It
// reports false if ctx ended first.
func (c *client) waitPoll(ctx context.Context, d time.Duration) bool {
	if c.wakeUp.Load() {
		d = max(d, wakePollInterval)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-c.wake:
		return true
	case <-t.C:
		return true
	}
}
