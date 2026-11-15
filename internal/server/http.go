// Package server serves the bridge's own HTTP surface: liveness, readiness and
// Prometheus metrics. It is deliberately small: everything it reports is
// injected through Deps so tests need no journal, orchestrator or network.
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

// heartbeatMaxAge is how old the last successful Multica heartbeat may be for
// the bridge to report ready.
const heartbeatMaxAge = 60 * time.Second

// pingTimeout bounds the readiness journal check.
const pingTimeout = 2 * time.Second

// shutdownTimeout bounds graceful HTTP shutdown.
const shutdownTimeout = 10 * time.Second

// MetricsHandler is the subset of *metrics.Metrics the server serves.
type MetricsHandler interface {
	Handler() http.Handler
}

// Deps is the server's collaborator set.
type Deps struct {
	// Addr overrides the listen address; empty means DefaultAddr.
	Addr string
	// Metrics serves GET /metrics. Required.
	Metrics MetricsHandler
	// JournalPing checks journal reachability for readiness.
	JournalPing func(context.Context) error
	// LastHeartbeat returns the time of the last successful Multica heartbeat.
	LastHeartbeat func() time.Time
	// Logger receives lifecycle logs. Nil discards.
	Logger *slog.Logger
}

// NewHandler builds the HTTP handler from deps without binding a port, so tests can exercise the routes directly.
func NewHandler(deps Deps) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/healthz", getOnly(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})))
	mux.Handle("/readyz", getOnly(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reason := readiness(r.Context(), deps); reason != "" {
			http.Error(w, reason, http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})))
	// /metrics is unauthenticated by design: it exposes only status counters.
	// The listen address (:8085) is assumed to be reachable only from the
	// cluster network / Prometheus; restrict it with a NetworkPolicy otherwise.
	mux.Handle("/metrics", deps.Metrics.Handler())
	return mux
}

// getOnly rejects methods other than GET and HEAD with 405. HEAD is allowed
// because probes and load balancers commonly use it; net/http discards the body.
func getOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", http.MethodGet+", "+http.MethodHead)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// readiness returns a short, non-secret reason when the bridge is not ready,
// or "" when it is.
func readiness(ctx context.Context, deps Deps) string {
	if deps.JournalPing != nil {
		pctx, cancel := context.WithTimeout(ctx, pingTimeout)
		defer cancel()
		if err := deps.JournalPing(pctx); err != nil {
			return "journal unreachable"
		}
	}
	if deps.LastHeartbeat == nil {
		return "heartbeat not recorded"
	}
	last := deps.LastHeartbeat()
	if last.IsZero() {
		return "heartbeat not recorded"
	}
	if time.Since(last) > heartbeatMaxAge {
		return "heartbeat stale"
	}
	return ""
}

// idleTimeout bounds how long an idle keep-alive connection is kept open;
// without it connections are held forever.
const idleTimeout = 60 * time.Second

func newServer(deps Deps) *http.Server {
	return &http.Server{
		Handler:           NewHandler(deps),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       idleTimeout,
	}
}

// Run serves the handler on deps.Addr until ctx is cancelled, then shuts down
// gracefully. Cancellation is a normal exit and returns nil.
func Run(ctx context.Context, deps Deps) error {
	logger := deps.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	addr := deps.Addr
	if addr == "" {
		addr = DefaultAddr
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := newServer(deps)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()
	logger.Info("http server listening", "addr", ln.Addr().String())

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}

	// Shutdown gets an independent deadline: ctx is already cancelled.
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
		return err
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
