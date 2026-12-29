//go:build promreader

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
)

const archivedTopkHash = "a6964e0dd1362da625d81fe5c4b8de26049b5bf208da1fc773b903aea827cca1"

type topkReplay struct {
	handler http.Handler
	query   string
}

var loadTopkReplay = sync.OnceValues(func() (*topkReplay, error) {
	file, err := os.Open(os.Getenv("PROMREADER_TOPK_DUMP"))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var input struct {
		Query, Start, End, Step string
		SelectStart, SelectEnd  int64
		Rows                    []struct {
			Labels []string
			Points []struct {
				Time int64
				Bits uint64
			}
		}
	}
	if err := gob.NewDecoder(file).Decode(&input); err != nil {
		return nil, err
	}
	if len(input.Rows) == 0 {
		return nil, fmt.Errorf("empty Select dump")
	}
	rows := make([]prom.SelectSeries, len(input.Rows))
	for i, row := range input.Rows {
		samples := make([]prom.SelectSample, len(row.Points))
		for j, p := range row.Points {
			samples[j] = prom.SelectSample{Timestamp: p.Time, Value: math.Float64frombits(p.Bits)}
		}
		rows[i] = prom.SelectSeries{Labels: labels.FromStrings(row.Labels...), Samples: samples}
	}
	expr, err := parser.NewParser(parser.Options{}).ParseExpr(input.Query)
	if err != nil {
		return nil, err
	}
	selector := expr.(*parser.AggregateExpr).Expr.(*parser.VectorSelector)
	request := prom.SelectRequest{Tenant: "replay", Start: input.SelectStart, End: input.SelectEnd}
	for _, m := range selector.LabelMatchers {
		request.Matchers = append(request.Matchers, prom.Matcher{Name: m.Name, Value: m.Value, Type: m.Type.String()})
	}
	encoded := prom.EncodeSelectRequest(request)
	transport := localSelectTransport{
		selectRows: func(w http.ResponseWriter, r *http.Request) (*prom.SelectResponse, *prom.LimitError) {
			body, err := io.ReadAll(r.Body)
			if err != nil || !bytes.Equal(body, encoded) {
				http.Error(w, fmt.Sprintf("Select request differs from the dump: got %x want %x", body, encoded), http.StatusBadRequest)
				return nil, nil
			}
			w.Header().Set("Content-Type", "application/x-carbon-prometheus-protobuf")
			return &prom.SelectResponse{Series: slices.Clone(rows)}, nil
		},
		wire: topkUnexpectedTransport{},
	}
	api, err := promapi.NewWithBackendTransport("http://127.0.0.1", transport, []string{"replay"}, 24*time.Hour,
		promapi.DiscoveryOptions{}, promapi.QueryLimits{
			MaxSamples: math.MaxInt, MaxTotalLength: 12000 * time.Hour, MaxPartialLength: 768 * time.Hour,
		}, promapi.FrontendOptions{Engine: "strict", FrontendOnlyControl: true})
	if err != nil {
		return nil, err
	}
	query := url.Values{"start": {input.Start}, "end": {input.End}, "step": {input.Step}, "query": {input.Query}}
	mux := http.NewServeMux()
	api.RegisterQueries(mux, "")
	return &topkReplay{handler: mux, query: "/api/v1/query_range?" + query.Encode()}, nil
})

type topkUnexpectedTransport struct{}

func (topkUnexpectedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return nil, fmt.Errorf("unexpected wire request: %s %s", r.Method, r.URL.Path)
}

func openTopkReplay(t testing.TB) *topkReplay {
	t.Helper()
	if os.Getenv("PROMREADER_TOPK_DUMP") == "" {
		t.Skip("set PROMREADER_TOPK_DUMP to replay the real Select input")
	}
	fixture, err := loadTopkReplay()
	if err != nil {
		t.Fatal(err)
	}
	return fixture
}

func (f *topkReplay) replay() *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, f.query, nil)
	r.Header.Set(promapi.TenantHeader, "replay")
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

func (f *topkReplay) check(t testing.TB, response *httptest.ResponseRecorder) {
	t.Helper()
	body := response.Body.Bytes()
	if response.Code != http.StatusOK {
		t.Fatalf("status %d: %s", response.Code, body)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(body))
	if hash != archivedTopkHash {
		t.Fatalf("body has %d bytes and SHA-256 %s, expected %s", len(body), hash, archivedTopkHash)
	}
	if path := os.Getenv("PROMREADER_TOPK_MASTER_BODY"); path != "" {
		master, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(body, master) {
			t.Fatal("response differs from master bytes")
		}
	}
}

func TestTopkSelectReplay(t *testing.T) {
	f := openTopkReplay(t)
	response := f.replay()
	f.check(t, response)
	if path := os.Getenv("PROMREADER_TOPK_WRITE_MASTER"); path != "" {
		if err := os.WriteFile(path, response.Body.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("status %d, %d bytes, SHA-256 %s", response.Code, response.Body.Len(), archivedTopkHash)
}

func BenchmarkTopkSelectReplay(b *testing.B) {
	f := openTopkReplay(b)
	b.ReportAllocs()
	var cpu time.Duration
	for b.Loop() {
		before := topkCPU(b)
		response := f.replay()
		cpu += topkCPU(b) - before
		b.StopTimer()
		f.check(b, response)
		b.StartTimer()
	}
	b.ReportMetric(float64(cpu.Nanoseconds())/float64(b.N), "cpu-ns/op")
}

func topkCPU(b *testing.B) time.Duration {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Fatal(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
