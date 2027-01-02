package carbonapi

import (
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/backend"
	backendnet "github.com/bookingcom/carbonapi/pkg/backend/net"
	"github.com/bookingcom/carbonapi/pkg/types"
	"go.uber.org/zap"
)

func TestRenderStoreBadRequest(t *testing.T) {
	const reason = "glob expands to too many paths"
	const callerBudget = 360 * time.Millisecond
	const delay = 220 * time.Millisecond // exceeds the old half-deadline cap
	longReason := strings.Repeat("x", 2048)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("target") {
		case "m.slow.*":
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
		case "m.long.*":
			http.Error(w, longReason, http.StatusBadRequest)
			return
		case "m.gzip.*":
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusBadRequest)
			gz := gzip.NewWriter(w)
			_, _ = gz.Write([]byte(reason))
			_ = gz.Close()
			return
		case "m.missing.*":
			http.NotFound(w, r)
			return
		case "m.unavailable.*":
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		case "m.timeout.*":
			<-r.Context().Done()
			return
		}
		http.Error(w, " \t"+reason+" \n", http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)

	for _, tc := range []struct {
		name, target, wantReason  string
		peer                      *partialRenderBackend
		rediscover, buffered, png bool
		storeTimeout              time.Duration
		wantStatus                int
	}{
		{name: "fast", target: "m.fast.*", wantStatus: 400, wantReason: reason},
		{name: "buffered", target: "m.fast.*", buffered: true, wantStatus: 400, wantReason: reason},
		{name: "compressed_reason", target: "m.gzip.*", wantStatus: 400, wantReason: reason},
		{name: "image_request", target: "m.fast.*", png: true, wantStatus: 400, wantReason: reason},
		{name: "long_reason", target: "m.long.*", wantStatus: 400, wantReason: longReason[:1024]},
		{name: "slow", target: "m.slow.*", wantStatus: 400, wantReason: reason},
		{name: "slow_rediscovered_replica", target: "m.slow.*", rediscover: true, wantStatus: 400, wantReason: reason,
			peer: &partialRenderBackend{path: "m.slow.*", cluster: "replicated", dc: "dc2", err: backendnet.ErrHTTPCode(503)}},
		{name: "same_group_not_found", target: "m.fast.*", wantStatus: 400, wantReason: reason,
			peer: &partialRenderBackend{path: "m.fast.leaf", cluster: "replicated", dc: "dc1", err: types.ErrMetricsNotFound}},
		{name: "other_group_not_found", target: "m.fast.*", wantStatus: 400, wantReason: reason,
			peer: &partialRenderBackend{path: "m.fast.leaf", cluster: "replicated", dc: "dc2", err: types.ErrMetricsNotFound}},
		{name: "data", target: "m.fast.*", wantStatus: 200,
			peer: &partialRenderBackend{path: "m.fast.leaf", cluster: "replicated", dc: "dc2"}},
		{name: "not_found_only", target: "m.missing.*", wantStatus: 200},
		{name: "unavailable_only", target: "m.unavailable.*", wantStatus: 500},
		{name: "store_timeout", target: "m.timeout.*", storeTimeout: 40 * time.Millisecond, wantStatus: 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.buffered {
				t.Setenv("CARBONAPI_STREAM_RENDER", "0")
			}
			store, err := backendnet.New(backendnet.Config{
				Address: server.URL, Client: server.Client(), Timeout: tc.storeTimeout, Cluster: "replicated", DC: "dc1",
			})
			if err != nil {
				t.Fatal(err)
			}
			stores := []backend.BackendImpl{store}
			if tc.peer != nil {
				stores = append(stores, tc.peer)
			}
			app := partialRenderAppOf(t, stores...)
			app.config.Timeouts.Global = callerBudget
			if tc.rediscover {
				app.TopLevelDomainCache.Set("tlds", map[string][]*backend.Backend{"m": {&app.Backends[1]}}, 0, 300)
			}
			params := url.Values{"target": {tc.target}, "from": {"1794392400"}, "until": {"1794393000"}}
			if !tc.png {
				params.Set("format", "json")
			}
			response := httptest.NewRecorder()
			app.renderHandler(response, httptest.NewRequest(http.MethodGet, "/render?"+params.Encode(), nil), zap.NewNop())
			if response.Code != tc.wantStatus {
				t.Fatalf("HTTP %d, want %d: %s", response.Code, tc.wantStatus, response.Body)
			}
			if tc.wantReason != "" {
				want := "Bad Request (400) Details: " + tc.wantReason + "\n"
				if response.Body.String() != want {
					t.Fatalf("body = %q, want %q", response.Body, want)
				}
			}
			switch tc.name {
			case "data":
				assertPartialRenderValue(t, response, 99)
			case "not_found_only":
				if response.Body.String() != "[]" {
					t.Fatalf("not-found body = %q, want []", response.Body)
				}
			}
		})
	}
}
