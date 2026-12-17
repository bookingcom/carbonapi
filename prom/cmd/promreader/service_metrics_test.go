//go:build promreader

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

func TestOperatorServiceMetrics(t *testing.T) {
	var failSelect bool
	api := readinessTestAPI(t, localSelectTransport{
		selectRows: func(w http.ResponseWriter, r *http.Request) (*prom.SelectResponse, *prom.LimitError) {
			if failSelect {
				w.WriteHeader(http.StatusInternalServerError)
			}
			w.Header().Set("Content-Type", r.Header.Get("Content-Type"))
			return &prom.SelectResponse{}, nil
		},
	})
	cfg := readerConfig{Prefix: "/edge", OperatorMetrics: true}
	router := readerHandler(api, cfg, new(readiness))
	cases := []struct {
		path, route, method string
		code                int
		authorized          bool
	}{
		{"/api/v1/query?query=up&time=6", "query", http.MethodGet, 200, true},
		{"/prometheus/api/v1/query?query=up&time=6", "query", http.MethodGet, 500, true},
		{"/api/v1/query?query=%28&time=6", "query", http.MethodGet, 400, true},
		{"/prometheus/api/v1/query_range?query=1&start=1&end=3&step=1", "query_range", http.MethodGet, 200, true},
		{"/prometheus/api/v1/series", "series", http.MethodGet, 401, false},
		{"/prometheus/api/v1/labels", "labels", http.MethodGet, 401, false},
		{"/prometheus/api/v1/label/private_label_name/values", "label_values", http.MethodGet, 401, false},
		{"/prometheus/api/v1/metadata", "metadata", http.MethodPost, 405, false},
		{"/prometheus/api/v1/read", "remote_read", http.MethodPost, 200, true},
		{"/prometheus/api/v1/status/buildinfo", "buildinfo", http.MethodGet, 200, false},
		{"/alertmanager/api/v1/status/buildinfo", "buildinfo", http.MethodGet, 200, false},
		{"/ready", "", http.MethodGet, 503, false},
		{"/no-such-route", "", http.MethodGet, 404, false},
	}
	want := make(map[string]int)
	for _, tc := range cases {
		failSelect = tc.code == http.StatusInternalServerError
		var body []byte
		if tc.route == "remote_read" {
			read := prompb.ReadRequest{AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{
				prompb.ReadRequest_STREAMED_XOR_CHUNKS,
			}}
			raw, err := read.Marshal()
			if err != nil {
				t.Fatal(err)
			}
			body = snappy.Encode(nil, raw)
		}
		r := httptest.NewRequest(tc.method, cfg.Prefix+tc.path, bytes.NewReader(body))
		if tc.authorized {
			r.Header.Set(promapi.TenantHeader, "example.team")
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatalf("%s: got %d, want %d (%s)", tc.path, w.Code, tc.code, w.Body)
		}
		if tc.route == "remote_read" && !w.Flushed {
			t.Fatal("instrumented streamed remote read did not flush")
		}
		if tc.route != "" {
			want[fmt.Sprintf(`route=%q,status_code=%q`, tc.route, fmt.Sprint(tc.code))]++
		}
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, cfg.Prefix+"/metrics", nil))
	got := w.Body.String()
	if w.Code != http.StatusOK || strings.Count(got, "\npromreader_http_request_duration_seconds_count{") != len(want) {
		t.Fatalf("unexpected request histogram series: %s", got)
	}
	for labels, count := range want {
		for _, line := range []string{
			fmt.Sprintf("promreader_http_request_duration_seconds_count{%s} %d", labels, count),
			fmt.Sprintf(`promreader_http_request_duration_seconds_bucket{%s,le="2.5"} %d`, labels, count),
		} {
			if !strings.Contains(got, "\n"+line+"\n") {
				t.Errorf("missing metric %s", line)
			}
		}
	}
	for _, outcome := range []string{"success", "error"} {
		line := fmt.Sprintf(`promreader_backend_select_attempts_total{backend_kind="in_process",outcome=%q} 1`, outcome)
		if !strings.Contains(got, "\n"+line+"\n") {
			t.Errorf("missing metric %s", line)
		}
	}
}
