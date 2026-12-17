package promapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/felixge/httpsnoop"
	"github.com/prometheus/client_golang/prometheus"
)

// RegisterMetrics enables reader instrumentation on the supplied operator
// registry. Call it once, before registering routes or serving requests.
func (a *API) RegisterMetrics(registry *prometheus.Registry) {
	buckets := []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120}
	a.requestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "promreader_http_request_duration_seconds",
		Help:    "Duration of completed public Prometheus API responses in seconds.",
		Buckets: buckets,
	}, []string{"route", "status_code"})
	queueWait := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "promreader_admission_queue_wait_seconds",
		Help:    "Time requests spent waiting in the query admission queue in seconds.",
		Buckets: buckets,
	}, []string{"outcome"})
	selectAttempts := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "promreader_backend_select_attempts_total",
		Help: "Backend Select attempts by transport and outcome.",
	}, []string{"backend_kind", "outcome"})
	registry.MustRegister(a.requestDuration, queueWait, selectAttempts)

	if a.admission != nil {
		a.admission.queueWait = queueWait
	}
	for i := range a.backends {
		b := &a.backends[i]
		b.selectMetrics = &selectMetrics{
			success:  selectAttempts.WithLabelValues(b.kind, "success"),
			failed:   selectAttempts.WithLabelValues(b.kind, "error"),
			canceled: selectAttempts.WithLabelValues(b.kind, "canceled"),
			declined: selectAttempts.WithLabelValues(b.kind, "declined"),
		}
	}
}

// Both public mounts of the same operation use the same fixed route label.
func (a *API) handle(mux *http.ServeMux, pattern, route string, handler http.HandlerFunc) {
	if a.requestDuration == nil {
		mux.HandleFunc(pattern, handler)
		return
	}
	mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		response := httpsnoop.CaptureMetrics(handler, w, r)
		a.requestDuration.WithLabelValues(route, strconv.Itoa(response.Code)).Observe(response.Duration.Seconds())
	})
}

type selectMetrics struct {
	success, failed, canceled, declined prometheus.Counter
}

func (m *selectMetrics) observe(err error) {
	switch {
	case err == nil:
		m.success.Inc()
	case errors.Is(err, errSelectCapabilityDeclined):
		m.declined.Inc()
	case errors.Is(err, context.Canceled):
		m.canceled.Inc()
	default:
		m.failed.Inc()
	}
}
