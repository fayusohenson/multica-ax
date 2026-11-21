// Package server serves the bridge's own HTTP surface: liveness, readiness and
// Prometheus metrics.
package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// DefaultAddr is the bridge's default listen address.
const DefaultAddr = ":8085"

const (
	heartbeatMaxAge = 60 * time.Second
	pingTimeout     = 2 * time.Second
	shutdownTimeout = 10 * time.Second
)

// MetricsHandler is the subset of *metrics.Metrics the server serves.
type MetricsHandler interface {
	Handler() http.Handler
}

// Deps is the server's collaborator set.
type Deps struct {
	// Metrics serves GET /metrics. Required.
	Metrics MetricsHandler
	// JournalPing checks journal reachability for readiness; nil skips it.
	JournalPing func(context.Context) error
	// LastHeartbeat returns the time of the last successful Multica heartbeat.
	LastHeartbeat func() time.Time
	// Logger receives lifecycle logs; nil discards them.
	Logger *slog.Logger
}

func newHandler(deps Deps) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if reason := readiness(r.Context(), deps); reason != "" {
			http.Error(w, reason, http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	// /metrics is unauthenticated: it exposes only status counters, and the
	// listener is expected to be reachable from the cluster network only.
	mux.Handle("/metrics", deps.Metrics.Handler())
	return mux
}

// readiness returns a short, non-secret reason the bridge is not ready, or ""
// when it is.
func readiness(ctx context.Context, deps Deps) string {
	if deps.JournalPing != nil {
		pctx, cancel := context.WithTimeout(ctx, pingTimeout)
		defer cancel()
		if err := deps.JournalPing(pctx); err != nil {
			return "journal unreachable"
		}
	}
	var last time.Time
	if deps.LastHeartbeat != nil {
		last = deps.LastHeartbeat()
	}
	switch {
	case last.IsZero():
		return "heartbeat not recorded"
	case time.Since(last) > heartbeatMaxAge:
		return "heartbeat stale"
	default:
		return ""
	}
}

// Run serves on DefaultAddr until ctx is cancelled, then shuts down gracefully.
// Cancellation is a normal exit and returns nil.
func Run(ctx context.Context, deps Deps) error {
	ln, err := net.Listen("tcp", DefaultAddr)
	if err != nil {
		return err
	}
	return serve(ctx, ln, deps)
}

// serve serves on ln until ctx is cancelled and owns closing it.
func serve(ctx context.Context, ln net.Listener, deps Deps) error {
	logger := deps.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	srv := &http.Server{
		Handler:           newHandler(deps),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	logger.Info("http server listening", "addr", ln.Addr().String())

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	// ctx is already cancelled, so shutdown needs its own deadline.
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
		return err
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
