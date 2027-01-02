//go:build promreader

package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

type orderedHistoryFixture struct{ storage.Series }

func (orderedHistoryFixture) FloatOnly() bool { return true }

// spec: Strict queries over in-process history open an owned iterator and offer eligible grouped counter ranges on the first Select without HTTP.
func TestPerfHistoryIteratorReachesStrictEngine(t *testing.T) {
	const tenant = "example"
	key := labels.FromStrings("__name__", "up", "job", "archive")
	samples := []prom.SelectSample{{Timestamp: 1000, Value: 13}, {Timestamp: 2000, Value: 17}, {Timestamp: 3000, Value: 19}}
	var iterators atomic.Int32
	run := func(t *testing.T, path, query string, encoded bool) *httptest.ResponseRecorder {
		t.Helper()
		grouped := strings.HasPrefix(query, "sum(")
		transport := localSelectTransport{
			historyCounterRange: func(tenant string) bool { return tenant == "example" },
			selectRows: func(w http.ResponseWriter, r *http.Request) (*prom.SelectResponse, *prom.LimitError) {
				if r.Header.Get(prom.SelectSamplesHeader) != prom.SelectHistoryChunksMode {
					t.Error("strict engine did not offer history iterators")
				}
				if grouped && r.Header.Get(prom.SelectAggregateHeader) != prom.SelectRangePushdownMode {
					t.Error("strict engine did not offer grouped range before the decline")
				}
				w.Header().Set("Content-Type", "application/x-carbon-prometheus-protobuf")
				row := prom.SelectSeries{Labels: key, Samples: samples}
				if encoded {
					row.Samples = nil
					row.Encoded = orderedHistoryFixture{&storage.SeriesEntry{Lset: key, SampleIteratorFn: func(chunkenc.Iterator) chunkenc.Iterator {
						iterators.Add(1)
						return storage.NewListSeriesIterator(localRangeSamples(samples))
					}}}
				}
				return &prom.SelectResponse{Series: []prom.SelectSeries{row}}, nil
			},
			wire: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					t.Errorf("typed Select went to the wire: %s", r.URL)
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: http.NoBody}, nil
			}),
		}
		api, err := promapi.NewWithBackendTransport("http://127.0.0.1:1", transport, []string{tenant}, 0,
			promapi.DiscoveryOptions{}, promapi.QueryLimits{}, promapi.FrontendOptions{Engine: "strict"})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
			"/prometheus/api/v1/"+path+"?query="+url.QueryEscape(query)+"&time=2.5&start=1&end=3&step=1", nil)
		request.Header.Set(promapi.TenantHeader, tenant)
		w := httptest.NewRecorder()
		readerHandler(api, readerConfig{}, new(readiness)).ServeHTTP(w, request)
		return w
	}
	for _, path := range []string{"query", "query_range"} {
		for _, query := range []string{"up", "rate(up[2s])", "sum(rate(up[2s]))"} {
			t.Run(path+"/"+query, func(t *testing.T) {
				before := iterators.Load()
				want, got := run(t, path, query, false), run(t, path, query, true)
				if want.Code != http.StatusOK || got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
					t.Fatalf("owned floats %d %s, encoded %d %s", want.Code, want.Body, got.Code, got.Body)
				}
				if iterators.Load() == before {
					t.Fatal("strict engine never opened the encoded iterator")
				}
			})
		}
	}
}
