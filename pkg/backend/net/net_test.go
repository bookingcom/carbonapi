package net

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	wire "github.com/bookingcom/carbonapi/pkg/types/encoding/carbonapi_v2"
	"github.com/bookingcom/carbonapi/pkg/util"
	"go.uber.org/zap"
)

// spec: Building an uncompressed Graphite backend HTTP request with an existing request ID uses at most six heap allocations.
func TestPerfBackendHTTPRequestAllocations(t *testing.T) {
	ctx := util.WithUUID(t.Context())
	address := &url.URL{Scheme: "http", Host: "example.test", Path: "/render"}
	var req *http.Request
	var err error
	backend := NetBackend{}
	allocations := testing.AllocsPerRun(20, func() { req, err = backend.request(ctx, address) })
	if err != nil || req == nil || req.Context() != ctx || req.URL != address || req.Header.Get("X-CTX-CarbonAPI-UUID") != util.GetUUID(ctx) {
		t.Fatalf("backend request lost its context, URL or request ID: %v", err)
	}
	if allocations > 6 {
		t.Fatalf("backend request used %g allocations, want at most six", allocations)
	}
}

// spec: A default Graphite HTTP render of the 1,440-point sparse gzip fixture retains no dense point arrays while waiting for replica merge.
func TestPerfDefaultRenderPendingPoints(t *testing.T) {
	t.Setenv("CARBONAPI_STREAM_RENDER", "")
	t.Setenv("CARBONAPI_NATIVE_GZIP", "")
	t.Setenv("CARBONAPI_PACK_BACKEND_POINTS", "")
	sparse := types.Metric{Name: "metric.sparse", StartTime: 1, StopTime: 1441, StepTime: 1, Values: make([]float64, 1440), IsAbsent: make([]bool, 1440)}
	for index := range sparse.Values {
		sparse.IsAbsent[index] = index%31 != 0
		if !sparse.IsAbsent[index] {
			sparse.Values[index] = float64(index)
		}
	}
	body, err := wire.RenderEncoder([]types.Metric{sparse})
	if err != nil {
		t.Fatal(err)
	}
	server := store(body)
	defer server.Close()
	backend, err := New(Config{Address: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	metrics, err := backend.RenderPacked(t.Context(), types.NewRenderRequest([]string{sparse.Name}, sparse.StartTime, sparse.StopTime))
	if err != nil || len(metrics) != 1 {
		t.Fatalf("sparse gzip render returned %d metrics, error %v", len(metrics), err)
	}
	if values, absences := cap(metrics[0].Values), cap(metrics[0].IsAbsent); values != 0 || absences != 0 {
		t.Errorf("pending sparse replica retains %d dense values and %d absence slots, want neither", values, absences)
	}
	merged, _ := types.MergeMetrics([][]types.Metric{metrics}, cfg.RenderReplicaMismatchConfig{}, zap.NewNop())
	if len(merged) != 1 || len(merged[0].Values) != len(sparse.Values) || merged[0].IsAbsent[31] || merged[0].Values[31] != 31 || !merged[0].IsAbsent[32] {
		t.Fatal("replica merge did not recover the original sparse points")
	}
}

func TestRenderOptimizationOptOuts(t *testing.T) {
	flags := []string{"CARBONAPI_STREAM_RENDER", "CARBONAPI_NATIVE_GZIP", "CARBONAPI_PACK_BACKEND_POINTS"}
	for _, disabled := range flags {
		t.Run(disabled, func(t *testing.T) {
			for _, flag := range flags {
				t.Setenv(flag, "1")
			}
			t.Setenv(disabled, "0")
			backend, err := New(Config{Address: "localhost:8080"})
			if err != nil {
				t.Fatal(err)
			}
			for index, enabled := range []bool{backend.streamRender, backend.nativeGzip, backend.packRender} {
				if want := flags[index] != disabled; enabled != want {
					t.Errorf("%s enabled = %v with %s disabled, want %v", flags[index], enabled, disabled, want)
				}
			}
		})
	}
}

func TestAddress(t *testing.T) {
	b, err := New(Config{
		Address: "localhost:8080",
	})
	if err != nil {
		t.Error(err)
		return
	}

	exp := "localhost:8080"

	if b.address != "localhost:8080" {
		t.Errorf("Expected %s, got '%s'", exp, b.address)
	}

	if b.scheme != "http" {
		t.Errorf("Expected http scheme, got '%s'", b.scheme)
	}

	b, err = New(Config{
		Address: "https://localhost:8080",
	})
	if err != nil {
		t.Error(err)
		return
	}

	if b.address != "localhost:8080" {
		t.Errorf("Expected %s, got '%s'", exp, b.address)
	}

	if b.scheme != "https" {
		t.Errorf("Expected http scheme, got '%s'", b.scheme)
	}
}

func TestContains(t *testing.T) {
	b, err := New(Config{})
	if err != nil {
		t.Error(err)
		return
	}

	b.cache.setAll(1, func(int) string { return "foo" })

	if ok := b.Contains([]string{"foo"}); !ok {
		t.Error("Expected true")
	}

	if ok := b.Contains([]string{"foo.bar"}); ok {
		t.Error("Expected false")
	}

	if ok := b.Contains([]string{"bar"}); ok {
		t.Error("Expected false")
	}

	if ok := b.Contains([]string{"bar", "foo"}); !ok {
		t.Error("Expected true")
	}

	if ok := b.Contains([]string{"*"}); ok {
		t.Error("Expected false")
	}

	b.cache = newPathCache(time.Minute)
	if ok := b.Contains([]string{"foo"}); ok {
		t.Error("Expected false")
	}
}

func TestCall(t *testing.T) {
	exp := []byte("OK")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(exp)
	}))
	defer server.Close()

	b, err := New(Config{
		Address: server.URL,
		Client:  server.Client(),
	})
	if err != nil {
		t.Error(err)
		return
	}

	_, got, err := b.call(context.Background(), b.url("/render"), "render")
	if err != nil {
		t.Error(err)
	}

	if !bytes.Equal(got.data, exp) {
		t.Errorf("Bad response body\nExp %v\nGot %v", exp, got)
	}
}

func TestCallServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Bad", 500)
	}))

	addr := strings.TrimPrefix(server.URL, "http://")
	b, err := New(Config{
		Address: addr,
		Client:  server.Client(),
	})
	if err != nil {
		t.Error(err)
		return
	}

	_, _, err = b.call(context.Background(), b.url("/render"), "render")
	if err == nil {
		t.Error("Expected error")
	}
}

func TestCallTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	b, err := New(Config{
		Address: server.URL,
		Client:  server.Client(),
		Timeout: time.Nanosecond,
	})
	if err != nil {
		t.Error(err)
		return
	}

	_, _, err = b.call(context.Background(), b.url("/render"), "render")
	if err == nil {
		t.Error("Expected error")
	}
}

func TestDo(t *testing.T) {
	exp := []byte("OK")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(exp)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")
	b, err := New(Config{
		Address: addr,
		Client:  server.Client(),
	})
	if err != nil {
		t.Error(err)
		return
	}

	req, err := b.request(context.Background(), b.url("/render"))
	if err != nil {
		t.Error(err)
	}

	_, got, err := b.do(req, "")
	if err != nil {
		t.Error(err)
	}

	if !bytes.Equal(got.data, exp) {
		t.Errorf("Bad response body\nExp %v\nGot %v", exp, got)
	}
}

func TestDoHTTPTimeout(t *testing.T) {
	d := time.Nanosecond
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * d)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")
	b, err := New(Config{
		Address: addr,
		Client:  server.Client(),
	})
	if err != nil {
		t.Error(err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()

	req, err := b.request(ctx, b.url("/render"))
	if err != nil {
		t.Error(err)
	}

	_, _, err = b.do(req, "")
	if err == nil {
		t.Errorf("Expected error")
	}
}
func TestDoHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Bad", 500)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")
	b, err := New(Config{
		Address: addr,
		Client:  server.Client(),
	})
	if err != nil {
		t.Error(err)
		return
	}

	req, err := b.request(context.Background(), b.url("/render"))
	if err != nil {
		t.Error(err)
	}

	_, _, err = b.do(req, "")
	if err == nil {
		t.Errorf("Expected error")
	}
}

func TestRequest(t *testing.T) {
	b, err := New(Config{Address: "localhost"})
	if err != nil {
		t.Error(err)
		return
	}

	_, err = b.request(context.Background(), b.url("/render"))
	if err != nil {
		t.Error(err)
	}
}

func TestURL(t *testing.T) {
	b, err := New(Config{Address: "localhost:8080"})
	if err != nil {
		t.Error(err)
		return
	}

	type setup struct {
		endpoint string
		expected *url.URL
	}

	setups := []setup{
		{
			endpoint: "/render",
			expected: &url.URL{
				Scheme: "http",
				Host:   "localhost:8080",
				Path:   "/render",
			},
		},
	}

	for i, s := range setups {
		s := s
		t.Run(fmt.Sprintf("%d: %s", i, s.endpoint), func(t *testing.T) {
			got := b.url(s.endpoint)

			if got.Scheme != s.expected.Scheme ||
				got.Host != s.expected.Host ||
				got.Path != s.expected.Path {
				t.Errorf("Bad url\nGot %s\nExp %s", got, s.expected)
			}
		})
	}
}

func TestCarbonapiv2RenderEncoder(t *testing.T) {
	u := &url.URL{}

	var from int32 = 100
	var until int32 = 200
	metrics := []string{"foo", "bar"}

	gotURL := carbonapiV2RenderEncoder(u, from, until, metrics)

	vals := gotURL.Query()

	if got := vals["from"]; len(got) != 1 || got[0] != "100" {
		t.Errorf("Expected from=100, got %v", got)
	}

	if got := vals["until"]; len(got) != 1 || got[0] != "200" {
		t.Errorf("Expected until=200, got %v", got)
	}

	got := vals["target"]
	if len(got) != 2 || got[0] != "foo" || got[1] != "bar" {
		t.Errorf("Bad target: got %v, expected %v", got, metrics)
	}
}

// spec: Encoding a Graphite render URL with two literal targets uses at most two heap allocations.
func TestPerfRenderEncoderAllocations(t *testing.T) {
	targets := []string{"service.api.requests", "service.worker.requests"}
	var encoded url.URL
	if got := testing.AllocsPerRun(25, func() {
		carbonapiV2RenderEncoder(&encoded, 100, 200, targets)
	}); got > 2 || encoded.RawQuery == "" {
		t.Fatalf("render encoder allocated %.0f times and produced %q", got, encoded.RawQuery)
	}
}

func TestCarbonapiv2InfoEncoder(t *testing.T) {
	u := &url.URL{}

	gotURL := carbonapiV2InfoEncoder(u, "foo")

	vals := gotURL.Query()

	if got := vals["target"]; len(got) != 1 || got[0] != "foo" {
		t.Errorf("Bad target: got %v", got)
	}

}

func TestCarbonapiv2FindEncoder(t *testing.T) {
	u := &url.URL{}

	gotURL := carbonapiV2FindEncoder(u, "foo")

	vals := gotURL.Query()

	if got := vals["query"]; len(got) != 1 || got[0] != "foo" {
		t.Errorf("Bad target: got %v", got)
	}

}
