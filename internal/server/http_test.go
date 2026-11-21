package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/fayusohenson/multica-ax/internal/metrics"
	"github.com/fayusohenson/multica-ax/internal/testutil/pipenet"
)

func pingOK(context.Context) error { return nil }

func heartbeatAt(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func readyDeps() Deps {
	return Deps{Metrics: metrics.New(), JournalPing: pingOK, LastHeartbeat: heartbeatAt(time.Now())}
}

func do(t *testing.T, h http.Handler, method, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	body, err := io.ReadAll(rec.Result().Body)
	require.NoError(t, err)
	return rec.Code, string(body)
}

func TestHealthz(t *testing.T) {
	code, _ := do(t, newHandler(Deps{Metrics: metrics.New()}), http.MethodGet, "/healthz")
	require.Equal(t, http.StatusOK, code)
}

func TestReadyz(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*Deps)
		wantCode int
		wantBody string
	}{
		{name: "fresh heartbeat", mutate: func(*Deps) {}, wantCode: http.StatusOK, wantBody: "ok"},
		{
			name:     "stale heartbeat",
			mutate:   func(d *Deps) { d.LastHeartbeat = heartbeatAt(time.Now().Add(-61 * time.Second)) },
			wantCode: http.StatusServiceUnavailable,
			wantBody: "heartbeat stale",
		},
		{
			name:     "zero heartbeat",
			mutate:   func(d *Deps) { d.LastHeartbeat = heartbeatAt(time.Time{}) },
			wantCode: http.StatusServiceUnavailable,
			wantBody: "heartbeat not recorded",
		},
		{
			name:     "no heartbeat source",
			mutate:   func(d *Deps) { d.LastHeartbeat = nil },
			wantCode: http.StatusServiceUnavailable,
			wantBody: "heartbeat not recorded",
		},
		{
			name: "journal unreachable",
			mutate: func(d *Deps) {
				d.JournalPing = func(context.Context) error { return errors.New("dial tcp: connection refused") }
			},
			wantCode: http.StatusServiceUnavailable,
			wantBody: "journal unreachable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deps := readyDeps()
			tt.mutate(&deps)
			code, body := do(t, newHandler(deps), http.MethodGet, "/readyz")
			require.Equal(t, tt.wantCode, code)
			require.Contains(t, body, tt.wantBody)
		})
	}
}

func TestMetricsEndpoint(t *testing.T) {
	m := metrics.New()
	m.IncRunState("done")
	code, body := do(t, newHandler(Deps{Metrics: m}), http.MethodGet, "/metrics")
	require.Equal(t, http.StatusOK, code)
	require.Contains(t, body, `multica_runs_total{state="done"} 1`)
}

func TestProbeMethods(t *testing.T) {
	h := newHandler(readyDeps())
	for _, path := range []string{"/healthz", "/readyz"} {
		code, _ := do(t, h, http.MethodHead, path)
		require.Equal(t, http.StatusOK, code, "HEAD %s", path)
		code, _ = do(t, h, http.MethodPost, path)
		require.Equal(t, http.StatusMethodNotAllowed, code, "POST %s", path)
	}
}

func TestServeCancelReturnsNil(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ln := pipenet.Listen()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, ln, Deps{Metrics: metrics.New()})
	}()

	// The server is up: a request through the listener is answered.
	hc := &http.Client{Transport: &http.Transport{DialContext: ln.DialContext}}
	resp, err := hc.Get("http://pipe/healthz")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}
