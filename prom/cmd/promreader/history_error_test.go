//go:build promreader

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

func TestHistoryErrorsThroughReader(t *testing.T) {
	const tenant = "example"
	const stale = "the bucket index is too old. It was last updated at 2001-09-09T01:46:40Z, which exceeds the maximum allowed staleness period of 1h0m0s (err-mimir-bucket-index-too-old)"
	read := prompb.ReadRequest{Queries: []*prompb.Query{{
		StartTimestampMs: 1000, EndTimestampMs: 6000,
		Matchers: []*prompb.LabelMatcher{{Name: "__name__", Value: "up"}},
	}}}
	raw, err := read.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for _, diagnostic := range []string{stale, "bucket index corrupted"} {
		t.Run(diagnostic, func(t *testing.T) {
			local := localSelectTransport{
				selectRows: func(w http.ResponseWriter, _ *http.Request) (*prom.SelectResponse, *prom.LimitError) {
					w.(interface{ SetSelectHistoryError(error) }).SetSelectHistoryError(errors.New(diagnostic))
					http.Error(w, "sealed Prometheus data unavailable", http.StatusInternalServerError)
					return nil, nil
				},
				wire: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: http.NoBody}, nil
				}),
			}
			api, err := promapi.NewWithBackendTransport("http://127.0.0.1:1", local, []string{tenant}, 24*time.Hour,
				promapi.DiscoveryOptions{}, promapi.QueryLimits{}, promapi.FrontendOptions{Engine: "strict"})
			if err != nil {
				t.Fatal(err)
			}
			router := readerHandler(api, readerConfig{}, new(readiness))
			message, err := json.Marshal(diagnostic)
			if err != nil {
				t.Fatal(err)
			}
			want := `{"status":"error","errorType":"internal","error":` + string(message) + "}"
			for _, prefix := range []string{"", "/prometheus"} {
				for _, path := range []string{
					"query?query=up&time=6",
					"query_range?query=up&start=1&end=6&step=1",
					"series?match%5B%5D=up&start=1&end=6",
					"labels?match%5B%5D=up&start=1&end=6",
					"label/__name__/values?start=1&end=6",
					"read",
				} {
					method, expected := http.MethodGet, want
					status := http.StatusInternalServerError
					if strings.HasPrefix(path, "labels?") || strings.HasPrefix(path, "label/") {
						status = http.StatusUnprocessableEntity
						expected = `{"status":"error","errorType":"execution","error":` + string(message) + "}"
					}
					var body io.Reader
					if path == "read" {
						method, expected = http.MethodPost, diagnostic+"\n"
						body = bytes.NewReader(snappy.Encode(nil, raw))
					}
					req := httptest.NewRequestWithContext(t.Context(), method, prefix+"/api/v1/"+path, body)
					req.Header.Set("X-Scope-OrgID", tenant)
					resp := httptest.NewRecorder()
					router.ServeHTTP(resp, req)
					if resp.Code != status || resp.Body.String() != expected {
						t.Errorf("%s/%s: %d %q, want %d %q", prefix, path, resp.Code, resp.Body, status, expected)
					}
				}
			}
		})
	}
}

func TestWireErrorsStayGeneric(t *testing.T) {
	const private = "private upstream diagnostic"
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader(private)),
		}, nil
	})
	api, err := promapi.NewWithBackendTransport("http://127.0.0.1:1", transport, []string{"example"}, 0,
		promapi.DiscoveryOptions{}, promapi.QueryLimits{}, promapi.FrontendOptions{Engine: "strict"})
	if err != nil {
		t.Fatal(err)
	}
	router := readerHandler(api, readerConfig{}, new(readiness))
	resp := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/query?query=up&time=6", nil)
	req.Header.Set("X-Scope-OrgID", "example")
	router.ServeHTTP(resp, req)
	if resp.Code != 500 || strings.Contains(resp.Body.String(), private) || !strings.Contains(resp.Body.String(), "select backend returned HTTP 500") {
		t.Fatalf("wire response: %d %q", resp.Code, resp.Body)
	}
}
