// Package metrics owns the bridge's Prometheus collectors. It uses a private
// registry (never the process-global default) so tests and embedded users get
// isolated scrapes, and exposes the metric families the runtime reports:
// runs by state and in-flight, claim→actor latency, actor resume latency, SSE
// event lag, transcript-post failures and reconciliation results.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the bridge's collectors and their private registry.
type Metrics struct {
	registry *prometheus.Registry

	runs          *prometheus.CounterVec
	inFlight      prometheus.Gauge
	claimToActor  prometheus.Histogram
	actorResume   prometheus.Histogram
	sseEventLag   prometheus.Histogram
	transcriptErr prometheus.Counter
	reconcile     *prometheus.CounterVec
}

// latencyBuckets cover the actor lifecycle without the 10s ceiling of
// prometheus.DefBuckets: a claim can legitimately wait minutes for the actor
// scheduler, and a resume (snapshot restore) is often tens of seconds.
var (
	resumeBuckets = []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300}
	claimBuckets  = []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}
	// Everything above the last bucket collapses to +Inf, so lag buckets must
	// reach past the tens of seconds transcript retries can produce.
	lagBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300}
)

// New builds a Metrics with its own registry. Each call is independent.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		runs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "multica_runs_total",
			Help: "Runs that reached a terminal state, by state (done, failed, cancelled).",
		}, []string{"state"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "multica_runs_in_flight",
			Help: "Runs currently executing (one per occupied concurrency slot).",
		}),
		claimToActor: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "multica_claim_to_actor_seconds",
			Help:    "Seconds from a claimed task entering HandleTask until its actor is ready.",
			Buckets: claimBuckets,
		}),
		actorResume: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "multica_actor_resume_seconds",
			Help:    "Seconds spent resuming an existing or crashed actor.",
			Buckets: resumeBuckets,
		}),
		sseEventLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "multica_sse_event_lag_seconds",
			Help:    "Seconds between a provider event's timestamp and its processing.",
			Buckets: lagBuckets,
		}),
		transcriptErr: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "multica_transcript_post_failures_total",
			Help: "Transcript posts that exhausted their retry budget.",
		}),
		reconcile: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "multica_reconcile_total",
			Help: "Reconciled runs by result (ok, error).",
		}, []string{"result"}),
	}
	m.registry.MustRegister(
		m.runs, m.inFlight, m.claimToActor, m.actorResume, m.sseEventLag, m.transcriptErr, m.reconcile,
	)
	return m
}

// IncRunState counts one run reaching a terminal state ("done", "failed",
// "cancelled").
func (m *Metrics) IncRunState(state string) {
	m.runs.WithLabelValues(state).Inc()
}

// IncRunsInFlight tracks runs occupying concurrency slots (+1 on start, -1 on
// release); a gauge stuck at MaxConcurrency while claims pile up is the alert.
func (m *Metrics) IncRunsInFlight(delta int) {
	m.inFlight.Add(float64(delta))
}

// ObserveClaimToActor records the claim→actor latency in seconds.
func (m *Metrics) ObserveClaimToActor(seconds float64) {
	m.claimToActor.Observe(seconds)
}

// ObserveActorResume records an actor resume duration in seconds.
func (m *Metrics) ObserveActorResume(seconds float64) {
	m.actorResume.Observe(seconds)
}

// ObserveSSEEventLag records the processing lag of a provider event in seconds.
func (m *Metrics) ObserveSSEEventLag(seconds float64) {
	m.sseEventLag.Observe(seconds)
}

// IncTranscriptPostFailure counts one transcript post that exhausted its retry
// budget.
func (m *Metrics) IncTranscriptPostFailure() {
	m.transcriptErr.Inc()
}

// IncReconcile counts one reconciled run by result ("ok", "error").
func (m *Metrics) IncReconcile(result string) {
	m.reconcile.WithLabelValues(result).Inc()
}

// Handler serves the private registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
