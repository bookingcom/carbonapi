package promapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
)

func TestRangeFrontendLabelOrder(t *testing.T) {
	t.Run("default", func(t *testing.T) { testRangeFrontendLabelOrder(t, engineRouteAPIWithOptions) })
	t.Run("HTTPS", func(t *testing.T) {
		testRangeFrontendLabelOrder(t, func(t *testing.T, data []engineFixtureSeries, split time.Duration, options FrontendOptions) *API {
			srv := httptest.NewTLSServer(engineFixtureBackend(t, data))
			t.Cleanup(srv.Close)
			return newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{}, split, options)
		})
	})
}

func testRangeFrontendLabelOrder(t *testing.T, newAPI func(*testing.T, []engineFixtureSeries, time.Duration, FrontendOptions) *API) {
	t.Helper()
	points := []promwire.Sample{{Timestamp: 11000, Value: 1}, {Timestamp: 13000, Value: 2}}
	data := []engineFixtureSeries{
		{"demo_order", []promwire.Label{{Name: "item", Value: "a"}, {Name: "zone", Value: "short-value"}}, points},
		{"demo_order", []promwire.Label{{Name: "item", Value: "a-b"}, {Name: "zone", Value: "long-value"}}, points},
		{"demo_order", []promwire.Label{{Name: "item_detail", Value: "a"}, {Name: "zone", Value: "long-name"}}, points},
	}
	stock := []string{"short-value", "long-value", "long-name"}
	merged := []string{"long-name", "long-value", "short-value"}
	for _, tc := range []struct {
		name, prefix string
		split        time.Duration
		cache        bool
		want         []string
	}{
		{name: "direct", split: 24 * time.Hour, want: stock},
		{name: "direct split", split: 2 * time.Second, want: stock},
		{name: "frontend without merge", prefix: "/prometheus", want: stock},
		{name: "frontend single extent", prefix: "/prometheus", split: 24 * time.Hour, want: merged},
		{name: "frontend split", prefix: "/prometheus", split: 2 * time.Second, want: merged},
		{name: "frontend cache only", prefix: "/prometheus", cache: true, want: merged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := FrontendOptions{Engine: "strict"}
			if tc.cache {
				options.ResultsCache = ResultsCacheOptions{MaxSizeBytes: 1 << 20}
			}
			api := newAPI(t, data, tc.split, options)
			mux := http.NewServeMux()
			api.RegisterQueries(mux, "")
			for _, expr := range []string{"demo_order", "topk(3, demo_order)", "bottomk(3, demo_order)"} {
				params := url.Values{"start": {"11"}, "end": {"13"}, "step": {"1"}, "query": {expr}}
				response := (engineRouteRequest{tc.prefix, "query_range", params}).serve(mux)
				if response.Code != http.StatusOK {
					t.Fatalf("status %d: %s", response.Code, response.Body)
				}
				var body struct {
					Data struct {
						Result []struct {
							Metric map[string]string
							Values [][]json.RawMessage
						}
					}
				}
				if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				var order []string
				for _, series := range body.Data.Result {
					order = append(order, series.Metric["zone"])
					if len(series.Values) != 3 || string(series.Values[0][1]) != `"1"` || string(series.Values[2][1]) != `"2"` {
						t.Fatalf("unexpected values for %s: %s", series.Metric["zone"], response.Body)
					}
				}
				if !slices.Equal(order, tc.want) {
					t.Fatalf("%s: series order %v, want %v", expr, order, tc.want)
				}
			}
		})
	}
}
