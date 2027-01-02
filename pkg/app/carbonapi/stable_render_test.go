package carbonapi

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bookingcom/carbonapi/pkg/cache"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	exprtypes "github.com/bookingcom/carbonapi/pkg/expr/types"
	"github.com/bookingcom/carbonapi/pkg/parser"
	"github.com/bookingcom/carbonapi/pkg/types"
	wire "github.com/bookingcom/carbonapi/pkg/types/encoding/carbonapi_v2"
	"github.com/bookingcom/carbonapi/pkg/util"
	"github.com/dgryski/go-expirecache"
	"go.uber.org/zap"
)

type fixedFindCache struct {
	cache.NullCache
	response []byte
}

func (cached fixedFindCache) Get(string) ([]byte, error) { return cached.response, nil }

// spec: Without a batching opt-in, Graphite renders with different target sets reuse the store cache key of any shared literal target.
func TestPerfDefaultRenderCacheLocality(t *testing.T) {
	file, err := os.Open("../../../config/carbonapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	example, err := cfg.ParseAPIConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	for name, config := range map[string]cfg.API{"default": cfg.DefaultAPIConfig(), "example": example} {
		t.Run(name, func(t *testing.T) {
			for _, companion := range []string{"metric.a", "metric.b"} {
				fast, slow := perfRenderDispatch(t, config, []string{"metric.shared", companion})
				var shared int
				for _, req := range append(fast, slow...) {
					_, batchSize := util.RenderBatch(req.Ctx)
					if req.Path == "metric.shared" && len(req.Paths) <= 1 && batchSize <= 1 {
						shared++
					}
				}
				if shared != 1 {
					t.Errorf("render with %s dispatched the shared literal independently %d times, want once for store cache key reuse", companion, shared)
				}
			}
		})
	}
}

// spec: Default Graphite render dispatch keeps a 100-metric expansion on the fast queue and isolates a 20,000-metric expansion on the slow queue.
func TestPerfLargeRenderQueueIsolation(t *testing.T) {
	for _, count := range []int{100, 20_000} {
		paths := make([]string, count)
		for index := range paths {
			paths[index] = fmt.Sprintf("metric.%d", index)
		}
		fast, slow := perfRenderDispatch(t, cfg.DefaultAPIConfig(), paths)
		wantFast, wantSlow := count, 0
		if count > 100 {
			wantFast, wantSlow = 0, count
		}
		if gotFast, gotSlow := perfQueuedTargets(fast), perfQueuedTargets(slow); gotFast != wantFast || gotSlow != wantSlow {
			t.Errorf("%d metrics went to fast=%d slow=%d, want fast=%d slow=%d", count, gotFast, gotSlow, wantFast, wantSlow)
		}
	}
}

func perfQueuedTargets(requests []*RenderReq) int {
	var count int
	for _, req := range requests {
		count += max(1, len(req.Paths))
	}
	return count
}

func perfRenderDispatch(t *testing.T, config cfg.API, paths []string) (fast, slow []*RenderReq) {
	t.Helper()
	const glob = "metric.*"
	expression, _, err := parser.ParseExpr(glob)
	if err != nil {
		t.Fatal(err)
	}
	matches := types.Matches{Name: glob, Matches: make([]types.Match, 0, len(paths))}
	for _, path := range paths {
		matches.Matches = append(matches.Matches, types.Match{Path: path, IsLeaf: true})
	}
	body, err := wire.FindEncoder(matches)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = writer.Write(body)
	}))
	defer server.Close()
	config.ResolveGlobs = 1
	zipper := cfg.DefaultZipperConfig()
	zipper.Backends = []string{server.URL}
	logger := zap.NewNop()
	app := &App{config: config, ms: newPrometheusMetrics(config), TopLevelDomainCache: expirecache.New(0),
		findCache: cache.NullCache{}, stableRenderBatch: true, fastQ: make(chan *RenderReq, len(paths)), slowQ: make(chan *RenderReq, len(paths))}
	app.ZipperMetrics = NewZipperPrometheusMetrics(zipper)
	app.Backends, err = InitBackends(zipper, app.ZipperMetrics, &app.ms, logger)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		metrics := make(map[parser.MetricRequest][]*exprtypes.MetricData)
		partial := false
		_, _ = app.getTargetData(t.Context(), glob, expression, metrics, false, 1, 4, &carbonapipb.AccessLogDetails{}, logger, &partial)
	}()
	for {
		var req *RenderReq
		select {
		case req = <-app.fastQ:
			fast = append(fast, req)
		case req = <-app.slowQ:
			slow = append(slow, req)
		case <-done:
			return fast, slow
		}
		for range max(1, len(req.Paths)) {
			req.Results <- RenderResponse{error: types.ErrMetricsNotFound}
		}
	}
}

// spec: Graphite render globs incur no preflight find in passthrough mode or on a cache hit below 100 matches, and one find on a cache hit at 100 matches.
func TestPerfRenderGlobFindBudget(t *testing.T) {
	const glob = "metric.*"
	makeResponse := func(count int) []byte {
		t.Helper()
		matches := types.Matches{Name: glob}
		for index := range count {
			matches.Matches = append(matches.Matches, types.Match{Path: fmt.Sprintf("metric.%d", index), IsLeaf: true})
		}
		response, err := wire.FindEncoder(matches)
		if err != nil {
			t.Fatal(err)
		}
		return response
	}
	largeResponse := makeResponse(100)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/metrics/find/" && request.URL.Path != "/metrics/find" {
			http.NotFound(writer, request)
			return
		}
		calls.Add(1)
		writer.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = writer.Write(largeResponse)
	}))
	defer server.Close()
	config := cfg.DefaultAPIConfig()
	zipper := cfg.DefaultZipperConfig()
	zipper.Backends = []string{server.URL}
	logger := zap.NewNop()
	app := &App{config: config, ms: newPrometheusMetrics(config), TopLevelDomainCache: expirecache.New(0)}
	app.ZipperMetrics = NewZipperPrometheusMetrics(zipper)
	var err error
	app.Backends, err = InitBackends(zipper, app.ZipperMetrics, &app.ms, logger)
	if err != nil {
		t.Fatal(err)
	}
	check := func(wantCalls int64, wantTargets int) {
		t.Helper()
		before := calls.Load()
		targets, err := app.getRenderRequests(context.Background(), parser.MetricRequest{Metric: glob}, true, &carbonapipb.AccessLogDetails{}, logger)
		if delta := calls.Load() - before; err != nil || delta != wantCalls || len(targets) != wantTargets {
			t.Fatalf("preflight calls = %d, targets = %d, error = %v; want %d calls and %d targets", delta, len(targets), err, wantCalls, wantTargets)
		}
		if wantTargets == 1 && targets[0] != glob {
			t.Fatalf("target = %q, want %q", targets[0], glob)
		}
	}
	app.findCache = fixedFindCache{response: makeResponse(99)}
	check(0, 1)
	app.findCache = fixedFindCache{response: largeResponse}
	check(1, 100)
	app.config.ResolveGlobs = 0
	check(0, 1)
}

// spec: A Graphite expression referencing two distinct metrics and repeating one dispatches exactly two fetches before waiting.
func TestPerfRenderExpressionDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const target = "sumSeries(a,b,a)"
		expression, _, err := parser.ParseExpr(target)
		if err != nil {
			t.Fatal(err)
		}
		config := cfg.DefaultAPIConfig()
		config.ResolveGlobs = 0
		app := &App{config: config, ms: newPrometheusMetrics(config), fastQ: make(chan *RenderReq, 3)}
		done := make(chan struct{})
		go func() {
			defer close(done)
			metrics := make(map[parser.MetricRequest][]*exprtypes.MetricData)
			partial := false
			_, _ = app.getTargetData(t.Context(), target, expression, metrics, false, 1, 4, &carbonapipb.AccessLogDetails{}, zap.NewNop(), &partial)
		}()
		synctest.Wait()
		queued := len(app.fastQ)
		paths := make(map[string]int)
		for {
			select {
			case req := <-app.fastQ:
				paths[req.Path]++
				req.Results <- RenderResponse{error: types.ErrMetricsNotFound}
			case <-done:
				if queued != 2 || len(paths) != 2 || paths["a"] != 1 || paths["b"] != 1 {
					t.Fatalf("%d requests queued before waiting, fetches by path: %v", queued, paths)
				}
				return
			}
		}
	})
}

// spec: Stable Graphite batching reduces 41 backend render calls to 11 without changing cache keys across repeats.
func TestPerfStableGroupsRealDriverParityAndBoundedProgress(t *testing.T) {
	var calls atomic.Int64
	var mu sync.Mutex
	var keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var raw []byte
		var err error
		if strings.HasPrefix(r.URL.Path, "/metrics/find") {
			matches := types.Matches{Name: "m.*"}
			for i := 0; i < 40; i++ {
				matches.Matches = append(matches.Matches, types.Match{Path: fmt.Sprintf("m.%02d", i), IsLeaf: true})
			}
			matches.Matches = append(matches.Matches, types.Match{Path: "m.missing", IsLeaf: true})
			raw, err = wire.FindEncoder(matches)
		} else if strings.HasPrefix(r.URL.Path, "/render") {
			calls.Add(1)
			targets := r.URL.Query()["target"]
			mu.Lock()
			keys = append(keys, strings.Join(targets, ","))
			mu.Unlock()
			var metrics []types.Metric
			for _, path := range targets {
				if path != "m.missing" {
					metrics = append(metrics, types.Metric{Name: path, StartTime: 1, StopTime: 4, StepTime: 1, Values: []float64{math.Copysign(0, -1), 42, math.Float64frombits(0x7ff8000000000015)}, IsAbsent: []bool{false, false, true}})
				}
			}
			if len(metrics) == 0 {
				http.NotFound(w, r)
				return
			}
			raw, err = wire.RenderEncoder(metrics)
		} else {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			t.Error(err)
			http.Error(w, "encode", 500)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Write(raw)
	}))
	defer server.Close()
	makeApp := func(stable bool) *App {
		config := cfg.DefaultAPIConfig()
		config.ResolveGlobs = 1
		config.RenderBatchSize = 1
		if stable {
			config.RenderBatchSize = 16
		}
		config.MaxConcurrentUpstreamRequests = 4
		config.ProcWorkers = 8
		config.QueueSize = 64
		z := cfg.DefaultZipperConfig()
		z.Backends = []string{server.URL}
		z.ProtocolBackends = nil
		z.BackendsByCluster = nil
		z.BackendsByDC = nil
		z.BackendQueueSize = 256
		z.ConcurrencyLimitPerServer = 128
		app := &App{config: config, ZipperConfig: z, stableRenderBatch: stable, ms: newPrometheusMetrics(config), queryCache: cache.NullCache{}, findCache: cache.NullCache{}, TopLevelDomainCache: expirecache.New(0), fastQ: make(chan *RenderReq, 64), slowQ: make(chan *RenderReq, 64)}
		app.ZipperMetrics = NewZipperPrometheusMetrics(z)
		var err error
		app.Backends, err = InitBackends(z, app.ZipperMetrics, &app.ms, zap.NewNop())
		if err != nil {
			t.Fatal(err)
		}
		ProcessRequests(app, zap.NewNop())
		return app
	}
	request := func(app *App) ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		exp, _, err := parser.ParseExpr("m.*")
		if err != nil {
			return nil, err
		}
		metrics := make(map[parser.MetricRequest][]*exprtypes.MetricData)
		partial := false
		err, _ = app.getTargetData(ctx, "m.*", exp, metrics, false, 1, 4, &carbonapipb.AccessLogDetails{}, zap.NewNop(), &partial)
		if err != nil || !partial {
			return nil, fmt.Errorf("error/partial changed: %v %v", err, partial)
		}
		var plain []types.Metric
		for _, series := range metrics {
			for _, m := range series {
				plain = append(plain, m.Metric)
			}
		}
		if len(plain) != 40 {
			return nil, fmt.Errorf("got %d series", len(plain))
		}
		return wire.RenderEncoder(plain)
	}
	reference := makeApp(false)
	want, err := request(reference)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 41 {
		t.Fatalf("reference made %d calls", calls.Load())
	}
	candidate := makeApp(true)
	before := calls.Load()
	got, err := request(candidate)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("grouping changed point bits, absence, names or times")
	}
	if delta := calls.Load() - before; delta != 11 {
		t.Fatalf("group limit lost: got %d calls, want 11", delta)
	}
	mu.Lock()
	firstKeys := append([]string(nil), keys[41:]...)
	sort.Strings(firstKeys)
	mu.Unlock()
	for range 3 {
		got, err = request(candidate)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal("repeat changed output", err)
		}
	}
	mu.Lock()
	for repeat := 1; repeat < 4; repeat++ {
		current := append([]string(nil), keys[41+repeat*11:41+(repeat+1)*11]...)
		sort.Strings(current)
		if strings.Join(current, "|") != strings.Join(firstKeys, "|") {
			mu.Unlock()
			t.Fatal("backend cache keys changed across repeats")
		}
	}
	mu.Unlock()
	done := make(chan error, 8)
	for range 8 {
		go func() {
			got, err := request(candidate)
			if err == nil && !bytes.Equal(got, want) {
				err = fmt.Errorf("concurrent output changed")
			}
			done <- err
		}()
	}
	for range 8 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(6 * time.Second):
			t.Fatal("real request driver stalled with grouped concurrency limit")
		}
	}
}
