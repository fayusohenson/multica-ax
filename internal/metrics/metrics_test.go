package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

// scrape renders the private registry through Handler, exactly as the HTTP
// endpoint does.
func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("scrape status = %d, want 200", rec.Code)
	}
	body, err := io.ReadAll(rec.Result().Body)
	if err != nil {
		t.Fatalf("read scrape: %v", err)
	}
	return string(body)
}

func TestMetrics_AllFamiliesExposed(t *testing.T) {
	m := New()
	m.IncRunState("done")
	m.IncRunsInFlight(1)
	m.ObserveClaimToActor(1.5)
	m.ObserveActorResume(2.5)
	m.ObserveSSEEventLag(0.25)
	m.IncTranscriptPostFailure()
	m.IncReconcile("ok")

	body := scrape(t, m)
	for _, want := range []string{
		"multica_runs_total",
		`multica_runs_total{state="done"} 1`,
		"multica_runs_in_flight 1",
		"multica_claim_to_actor_seconds_bucket",
		"multica_claim_to_actor_seconds_count",
		"multica_claim_to_actor_seconds_sum",
		"multica_actor_resume_seconds_bucket",
		"multica_actor_resume_seconds_count",
		"multica_sse_event_lag_seconds_bucket",
		"multica_sse_event_lag_seconds_count",
		"multica_transcript_post_failures_total 1",
		"multica_reconcile_total",
		`multica_reconcile_total{result="ok"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape missing %q", want)
		}
	}
}

func TestMetrics_RegistriesArePrivate(t *testing.T) {
	a := New()
	b := New()
	a.IncRunState("done")
	if got := scrape(t, b); strings.Contains(got, `multica_runs_total{state="done"} 1`) {
		t.Fatal("two Metrics instances share state; the registry must be private")
	}
}
