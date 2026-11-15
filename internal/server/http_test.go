package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-substrate/internal/metrics"
)

func pingOK(context.Context) error { return nil }

func heartbeatAt(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func do(t *testing.T, h http.Handler, method, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	body, err := io.ReadAll(rec.Result().Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return rec.Code, string(body)
}

func TestHealthzOK(t *testing.T) {
	h := NewHandler(Deps{Metrics: metrics.New()})
	code, _ := do(t, h, http.MethodGet, "/healthz")
	if code != http.StatusOK {
		t.Fatalf("healthz = %d, want 200", code)
	}
}

func TestReadyzFresh(t *testing.T) {
	h := NewHandler(Deps{
		Metrics:       metrics.New(),
		JournalPing:   pingOK,
		LastHeartbeat: heartbeatAt(time.Now().Add(-5 * time.Second)),
	})
	code, _ := do(t, h, http.MethodGet, "/readyz")
	if code != http.StatusOK {
		t.Fatalf("readyz = %d, want 200", code)
	}
}

func TestReadyzStaleHeartbeat(t *testing.T) {
	h := NewHandler(Deps{
		Metrics:       metrics.New(),
		JournalPing:   pingOK,
		LastHeartbeat: heartbeatAt(time.Now().Add(-61 * time.Second)),
	})
	code, body := do(t, h, http.MethodGet, "/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("readyz = %d, want 503", code)
	}
	if !strings.Contains(body, "heartbeat") {
		t.Fatalf("readyz body = %q, want a heartbeat reason", body)
	}
}

func TestReadyzZeroHeartbeat(t *testing.T) {
	h := NewHandler(Deps{
		Metrics:       metrics.New(),
		JournalPing:   pingOK,
		LastHeartbeat: heartbeatAt(time.Time{}),
	})
	code, _ := do(t, h, http.MethodGet, "/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("readyz = %d, want 503", code)
	}
}

func TestReadyzJournalPingFails(t *testing.T) {
	h := NewHandler(Deps{
		Metrics:       metrics.New(),
		JournalPing:   func(context.Context) error { return errors.New("dial tcp: connection refused") },
		LastHeartbeat: heartbeatAt(time.Now()),
	})
	code, body := do(t, h, http.MethodGet, "/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("readyz = %d, want 503", code)
	}
	if !strings.Contains(body, "journal") {
		t.Fatalf("readyz body = %q, want a journal reason", body)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	m := metrics.New()
	m.IncRunState("done")
	h := NewHandler(Deps{Metrics: m})
	code, body := do(t, h, http.MethodGet, "/metrics")
	if code != http.StatusOK {
		t.Fatalf("metrics = %d, want 200", code)
	}
	if !strings.Contains(body, `multica_runs_total{state="done"} 1`) {
		t.Fatalf("metrics body missing the run counter:\n%s", body)
	}
}

func TestProbesAllowHEAD(t *testing.T) {
	h := NewHandler(Deps{
		Metrics:       metrics.New(),
		JournalPing:   pingOK,
		LastHeartbeat: heartbeatAt(time.Now()),
	})
	for _, path := range []string{"/healthz", "/readyz"} {
		code, _ := do(t, h, http.MethodHead, path)
		if code != http.StatusOK {
			t.Fatalf("HEAD %s = %d, want 200", path, code)
		}
	}
}

// Without an IdleTimeout, keep-alive connections are held open forever.
func TestNewServerTimeouts(t *testing.T) {
	srv := newServer(Deps{Metrics: metrics.New()})
	require.Equal(t, 5*time.Second, srv.ReadHeaderTimeout)
	require.Equal(t, idleTimeout, srv.IdleTimeout)
}

func TestRunCancelReturnsNil(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Deps{Addr: "127.0.0.1:0", Metrics: metrics.New()})
	}()
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run after cancel = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestProbesRejectNonGET(t *testing.T) {
	h := NewHandler(Deps{
		Metrics:       metrics.New(),
		JournalPing:   pingOK,
		LastHeartbeat: heartbeatAt(time.Now()),
	})
	for _, path := range []string{"/healthz", "/readyz"} {
		code, _ := do(t, h, http.MethodPost, path)
		if code != http.StatusMethodNotAllowed {
			t.Fatalf("POST %s = %d, want 405", path, code)
		}
	}
}
