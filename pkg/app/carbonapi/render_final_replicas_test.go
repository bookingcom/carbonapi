package carbonapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/backend"
	backendnet "github.com/bookingcom/carbonapi/pkg/backend/net"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/types"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func finalReplicasApp(t *testing.T, budget time.Duration, selected int, handlers ...http.HandlerFunc) *App {
	t.Helper()
	stores := make([]backend.BackendImpl, 0, len(handlers))
	for i, handle := range handlers {
		server := httptest.NewServer(handle)
		t.Cleanup(server.Close)
		store, err := backendnet.New(backendnet.Config{
			Address: server.URL, Client: server.Client(), Cluster: "replicated", DC: strconv.Itoa(i),
		})
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, store)
	}
	app := partialRenderAppOf(t, stores...)
	app.config.Timeouts.Global = budget
	route := make([]*backend.Backend, 0, selected)
	for i := range selected {
		route = append(route, &app.Backends[i])
	}
	app.TopLevelDomainCache.Set("tlds", map[string][]*backend.Backend{"example": route}, 0, 300)
	return app
}

func TestRenderFinalReplicasReturnSlowBadRequest(t *testing.T) {
	const budget = 600 * time.Millisecond
	const reason = "glob expands to too many paths"
	hang := func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	for _, tc := range []struct {
		name     string
		selected int
		delay    time.Duration
	}{
		{"all_selected", 3, 370 * time.Millisecond}, // past half the caller deadline
		{"rediscovered", 1, 200 * time.Millisecond}, // past half the remaining deadline
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rejections atomic.Int32
			reject := func(w http.ResponseWriter, r *http.Request) {
				timer := time.NewTimer(tc.delay)
				defer timer.Stop()
				select {
				case <-timer.C:
					rejections.Add(1)
					http.Error(w, reason, http.StatusBadRequest)
				case <-r.Context().Done():
				}
			}
			first, wantRejections := reject, int32(3)
			if tc.selected == 1 {
				first, wantRejections = hang, 2
			}
			app := finalReplicasApp(t, budget, tc.selected, first, reject, reject)
			params := url.Values{
				"target": {"alias(keepLastValue(sumSeries(sortByTotal(example.*))), 'All')"},
				"from":   {"-1h"},
				"format": {"json"},
			}
			req := httptest.NewRequest(http.MethodPost, "/render", strings.NewReader(params.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			w := httptest.NewRecorder()
			app.renderHandler(w, req, zap.NewNop())
			if want := "Bad Request (400) Details: " + reason + "\n"; w.Code != http.StatusBadRequest || w.Body.String() != want {
				t.Fatalf("HTTP %d: %s; want HTTP 400 with body %q", w.Code, w.Body, want)
			}
			if got := rejections.Load(); got != wantRejections {
				t.Fatalf("stores that returned HTTP 400 = %d, want %d", got, wantRejections)
			}
			t.Logf("HTTP %d: %s", w.Code, strings.TrimSpace(w.Body.String()))
		})
	}
}

func TestGroupedRenderFinalReplicasAllowConcurrentRediscovery(t *testing.T) {
	const reason = "invalid render target"
	const finalPath, fallbackPath = "example.metric", "fallback.metric"
	rediscovered := make(chan struct{})
	reject := func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-rediscovered:
			http.Error(w, reason, http.StatusBadRequest)
		case <-r.Context().Done():
		}
	}
	app := finalReplicasApp(t, 600*time.Millisecond, 3,
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("target") == fallbackPath {
				<-r.Context().Done()
				return
			}
			reject(w, r)
		},
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("target") == fallbackPath {
				close(rediscovered)
				coalescingBody(w, r)
				return
			}
			reject(w, r)
		},
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("target") == fallbackPath {
				http.NotFound(w, r)
				return
			}
			reject(w, r)
		})
	app.TopLevelDomainCache.Set("tlds", map[string][]*backend.Backend{
		"example":  {&app.Backends[0], &app.Backends[1], &app.Backends[2]},
		"fallback": {&app.Backends[0]},
	}, 0, 300)
	ctx, cancel := context.WithTimeout(context.Background(), app.config.Timeouts.Global)
	defer cancel()
	replies := sendGroupedRenderRequests(app, ctx, []string{finalPath, fallbackPath},
		1000000001, 1000000004, &carbonapipb.AccessLogDetails{}, zap.NewNop())
	var rejection types.ErrRenderBadRequest
	if !errors.As(replies[0].error, &rejection) || !strings.Contains(rejection.Error(), reason) {
		t.Fatalf("final fetch: got %v, want store rejection %q", replies[0].error, reason)
	}
	if replies[1].error != nil || len(replies[1].data) != 1 || replies[1].data[0].Metric.Name != fallbackPath {
		t.Fatalf("rediscovered fetch: got %+v, want %s", replies[1], fallbackPath)
	}
}

func TestRenderFinalReplicasStillCutSlowReplica(t *testing.T) {
	cuts := prometheus.NewCounter(prometheus.CounterOpts{Name: "final_replica_cuts"})
	backend.SetSlowReplicaGrace(backend.SlowReplicaGrace{Grace: 15 * time.Millisecond, Cancelled: cuts})
	t.Cleanup(func() { backend.SetSlowReplicaGrace(backend.SlowReplicaGrace{}) })
	app := finalReplicasApp(t, 600*time.Millisecond, 3,
		coalescingBody, coalescingBody, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	w := httptest.NewRecorder()
	params := coalescingParams()
	app.renderHandler(w, httptest.NewRequest(http.MethodGet, "/render?"+params.Encode(), nil), zap.NewNop())
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "example.metric") {
		t.Fatalf("HTTP %d: %s; want HTTP 200 with replica data", w.Code, w.Body)
	}
	if got := coalescingCount(cuts); got != 1 {
		t.Fatalf("slow replica cuts = %v, want 1", got)
	}
}
