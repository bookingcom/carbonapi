package promapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestAdmissionQueueMetrics(t *testing.T) {
	for _, tc := range []struct {
		outcome string
		code    int
	}{
		{"admitted", http.StatusOK},
		{"canceled", 499},
		{"timeout", http.StatusServiceUnavailable},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, err := NewWithFrontendOptions(nil, []string{"alpha"}, nil, 0, DiscoveryOptions{}, QueryLimits{Timeout: time.Second}, FrontendOptions{
					Admission: AdmissionOptions{MaxConcurrentQueries: 1, MaxQueuedQueries: 1},
				})
				if err != nil {
					t.Fatal(err)
				}
				registry := prometheus.NewRegistry()
				a.RegisterMetrics(registry)
				mux := http.NewServeMux()
				a.RegisterQueries(mux, "")
				release, err := a.admission.acquire(t.Context(), "alpha")
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				done := make(chan *httptest.ResponseRecorder, 1)
				const path = "/prometheus/api/v1/query?query=1&time=1"
				go func() { done <- schedulingRequest(ctx, mux, "alpha", path, "", "") }()
				synctest.Wait()
				rejected := schedulingRequest(t.Context(), mux, "alpha", path, "", "")
				if rejected.Code != http.StatusTooManyRequests {
					t.Fatalf("full queue: got %d (%s)", rejected.Code, rejected.Body)
				}
				switch tc.outcome {
				case "admitted":
					time.Sleep(10 * time.Millisecond)
					release()
				case "canceled":
					defer release()
					cancel()
				case "timeout":
					defer release()
				}

				if w := <-done; w.Code != tc.code {
					t.Fatalf("got %d, want %d (%s)", w.Code, tc.code, w.Body)
				}
				w := httptest.NewRecorder()
				promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				name := "promreader_admission_queue_wait_seconds_count"
				line := fmt.Sprintf(`%s{outcome=%q} 1`, name, tc.outcome)
				if got := w.Body.String(); strings.Count(got, "\n"+name+"{") != 1 || !strings.Contains(got, "\n"+line+"\n") {
					t.Fatalf("want exactly one queue observation %s, got %s", line, got)
				}
			})
		})
	}
}
