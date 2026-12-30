package promapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

// Record the actual evaluator ceiling via its storage planning callback.
// A small query can check the wiring without allocating at the default cap.
type sampleLimitRecorder struct {
	storage.MockQuerier
	limit int
}

func (q *sampleLimitRecorder) PrepareSelectDemand(_ *parser.EvalStmt, maxSamples int, _ bool) bool {
	q.limit = maxSamples
	return false
}

func (*sampleLimitRecorder) FinishSelectDemand() {}

func (*sampleLimitRecorder) SelectDemandParsed(context.Context, *storage.SelectHints, *parser.VectorSelector) storage.SeriesSet {
	return storage.EmptySeriesSet()
}

func TestExplicitZeroDisablesEvaluatorSampleLimit(t *testing.T) {
	const expression = "count_over_time(vector(1)[9ms:1ms])"
	const accepted = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[11,"9"]}]}}`
	const rejected = `{"status":"error","errorType":"execution","error":"query processing would load too many samples into memory in query execution"}`
	for _, tc := range []struct {
		name      string
		limits    QueryLimits
		wantLimit int
		code      int
		want      string
	}{
		{"default", QueryLimits{}, 50_000_000, http.StatusOK, accepted},
		{"explicit zero", QueryLimits{DisableSampleLimit: true}, math.MaxInt, http.StatusOK, accepted},
		{"explicit cap", QueryLimits{MaxSamples: 8}, 8, http.StatusUnprocessableEntity, rejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 0, DiscoveryOptions{}, tc.limits, FrontendOptions{Engine: "parallel"})
			if err != nil {
				t.Fatal(err)
			}
			probe := new(sampleLimitRecorder)
			query, err := api.engine.NewInstantQuery(t.Context(), &storage.MockQueryable{MockQuerier: probe}, nil, "vector(1)", time.Unix(11, 0))
			if err != nil {
				t.Fatal(err)
			}
			defer query.Close()
			if err := query.Exec(t.Context()).Err; err != nil {
				t.Fatal(err)
			}
			if probe.limit != tc.wantLimit {
				t.Fatalf("evaluator cap = %d, want %d", probe.limit, tc.wantLimit)
			}
			mux := http.NewServeMux()
			api.RegisterQueries(mux, "")
			got := strictFixtureRequest("/prometheus", "query", expression).serve(mux)
			if got.Code != tc.code || got.Body.String() != tc.want {
				t.Fatalf("got %d %s, want %d %s", got.Code, got.Body, tc.code, tc.want)
			}
		})
	}
}

func TestEngineSampleLimitUsesSelectedEvaluator(t *testing.T) {
	const accepted = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[11,"3333333333333334.5"]}]}}`
	const rejected = `{"status":"error","errorType":"execution","error":"query processing would load too many samples into memory in query execution"}`
	for _, tc := range []struct {
		engine string
		code   int
		want   string
	}{
		{"strict", http.StatusOK, accepted},
		{"prometheus", http.StatusUnprocessableEntity, rejected},
	} {
		t.Run(tc.engine, func(t *testing.T) {
			fixture := httptest.NewServer(engineFixtureBackend(t, strictEngineData()))
			t.Cleanup(fixture.Close)
			api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 0, DiscoveryOptions{}, QueryLimits{MaxSamples: 1}, FrontendOptions{Engine: tc.engine})
			if err != nil {
				t.Fatal(err)
			}
			api.backends = []backend{{url: fixture.URL, client: fixture.Client()}}
			mux := http.NewServeMux()
			api.RegisterQueries(mux, "")
			for _, prefix := range []string{"", "/prometheus"} {
				got := strictFixtureRequest(prefix, "query", "avg(demo_precise)").serve(mux)
				if got.Code != tc.code || got.Body.String() != tc.want || got.Header().Get("Content-Type") != "application/json" {
					t.Fatalf("%s: got %d %s %s, want %d %s", prefix, got.Code, got.Header().Get("Content-Type"), got.Body, tc.code, tc.want)
				}
			}
		})
	}
}

func TestFetchedChunkByteLimitMatchesOracle(t *testing.T) {
	// Mimir 3.0.1 accepted a 67-byte fetch at exactly 67 and at 68.
	// Use empty fixture series to isolate transport accounting from evaluation.
	const accepted = `{"status":"success","data":{"resultType":"vector","result":[]}}`
	const rejected = `{"status":"error","errorType":"execution","error":"the query exceeded the aggregated chunks size limit (limit: 66 bytes) (err-mimir-max-chunks-bytes-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-chunk-bytes-per-query, or contact your service administrator."}`
	for _, tc := range []struct {
		name   string
		limit  int64
		counts []int64
		code   int
		want   string
	}{
		{"backend rejection", 66, []int64{67}, 422, rejected},
		{"combined rejection", 66, []int64{40, 27}, 422, rejected},
		{"at the bound", 67, []int64{40, 27}, 200, accepted},
		{"above the bound", 68, []int64{67}, 200, accepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 0, DiscoveryOptions{}, QueryLimits{MaxFetchedChunkBytes: tc.limit}, FrontendOptions{Engine: "strict"})
			if err != nil {
				t.Fatal(err)
			}
			for _, count := range tc.counts {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if got := r.Header.Get(selectChunkBytesHeader); got != strconv.FormatInt(tc.limit, 10) {
						t.Errorf("chunk byte limit header = %q, want %d", got, tc.limit)
					}
					if count > tc.limit {
						http.Error(w, fmt.Sprintf("per-tenant limit exceeded: max_fetched_chunk_bytes_per_query (limit: %d)", tc.limit), http.StatusBadRequest)
						return
					}
					w.Header().Set("Content-Type", "application/x-carbon-prometheus-protobuf")
					w.Header().Set(selectChunkBytesHeader, strconv.FormatInt(count, 10))
					_, _ = w.Write([]byte{8, 1})
				}))
				t.Cleanup(srv.Close)
				api.backends = append(api.backends, backend{url: srv.URL, client: srv.Client()})
			}
			mux := http.NewServeMux()
			api.RegisterQueries(mux, "")
			for _, prefix := range []string{"", "/prometheus"} {
				got := strictFixtureRequest(prefix, "query", "demo_metric").serve(mux)
				if got.Code != tc.code || got.Body.String() != tc.want || got.Header().Get("Content-Type") != "application/json" {
					t.Fatalf("%s: got %d %s %s, want %d %s", prefix, got.Code, got.Header().Get("Content-Type"), got.Body, tc.code, tc.want)
				}
			}
		})
	}
}

func TestFetchedChunkByteLimitFollowsJoinDemand(t *testing.T) {
	// Native MQE's chunk limit did not fire for unmatched joins, including
	// a grouped sum multiplied by a scalar before matching.
	const empty = `{"status":"success","data":{"resultType":"vector","result":[]}}`
	for _, tc := range []struct {
		name, right, key string
		code             int
	}{
		{"unmatched", "demo_other", "other", http.StatusOK},
		{"matched", "demo_other", "shared", http.StatusUnprocessableEntity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(selectChunkBytesHeader) != "" {
					http.Error(w, "per-tenant limit exceeded: max_fetched_chunk_bytes_per_query (limit: 1)", http.StatusBadRequest)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				name, key := "demo_input", "shared"
				if bytes.Contains(body, []byte(tc.right)) {
					name, key = tc.right, tc.key
				}
				row := fixtureBytes(nil, 1, fixtureBytes(fixtureBytes(nil, 1, []byte("__name__")), 2, []byte(name)))
				row = fixtureBytes(row, 1, fixtureBytes(fixtureBytes(nil, 1, []byte("key")), 2, []byte(key)))
				w.Header().Set("Content-Type", "application/x-carbon-prometheus-protobuf")
				_, _ = w.Write(fixtureBytes([]byte{8, 1}, 2, row))
			}))
			t.Cleanup(server.Close)
			api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 0, DiscoveryOptions{}, QueryLimits{MaxFetchedChunkBytes: 1}, FrontendOptions{Engine: "strict"})
			if err != nil {
				t.Fatal(err)
			}
			api.backends = []backend{{url: server.URL, client: server.Client()}}
			mux := http.NewServeMux()
			api.RegisterQueries(mux, "")
			got := strictFixtureRequest("", "query", "sum by (key) (demo_input) / 2 * on (key) "+tc.right).serve(mux)
			want := empty
			if tc.code != http.StatusOK {
				want = fmt.Sprintf(`{"status":"error","errorType":"execution","error":%q}`, (fetchedChunkBytesLimitError{limit: 1}).Error())
			}
			if got.Code != tc.code || got.Body.String() != want {
				t.Fatalf("got %d %s, want %d %s", got.Code, got.Body, tc.code, want)
			}
		})
	}
}

func TestStrictInstantSubqueryLength(t *testing.T) {
	const accepted = `{"status":"success","data":{"resultType":"vector","result":[]}}`
	const rejected = `{"status":"error","errorType":"execution","error":"the query time range exceeds the limit (query length: 24h1m59.999s, limit: 24h0m0s) (err-mimir-max-query-length). To adjust the related per-tenant limit, configure -querier.max-partial-query-length, or contact your service administrator."}`
	for _, test := range []struct {
		name    string
		partial time.Duration
		status  int
		want    string
	}{
		{"total allows expanded selectors", 0, http.StatusOK, accepted},
		{"partial charges the expanded selector", 24 * time.Hour, http.StatusUnprocessableEntity, rejected},
	} {
		t.Run(test.name, func(t *testing.T) {
			api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 24*time.Hour,
				DiscoveryOptions{}, QueryLimits{MaxLength: 24 * time.Hour, MaxTotalLength: 24 * time.Hour, MaxPartialLength: test.partial},
				FrontendOptions{Engine: "strict"})
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			api.RegisterQueries(mux, "")
			params := url.Values{
				"query": {"sum_over_time(increase(missing[2m])[86400s:])"},
				"time":  {"1704067200"},
			}
			for _, prefix := range []string{"", "/prometheus"} {
				req := httptest.NewRequest(http.MethodGet, prefix+"/api/v1/query?"+params.Encode(), nil)
				req.Header.Set(TenantHeader, "demo")
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, req)
				if w.Code != test.status || w.Body.String() != test.want {
					t.Fatalf("%s returned %d %s, want %d %s", prefix, w.Code, w.Body, test.status, test.want)
				}
			}
		})
	}
}
