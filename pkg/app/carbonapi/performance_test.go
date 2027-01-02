package carbonapi

import (
	"bytes"
	"compress/gzip"
	"go/ast"
	"go/constant"
	"go/format"
	goparser "go/parser"
	"go/token"
	gotypes "go/types"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bookingcom/carbonapi/pkg/blocker"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	exprtypes "github.com/bookingcom/carbonapi/pkg/expr/types"
	"github.com/bookingcom/carbonapi/pkg/parser"
	"github.com/bookingcom/carbonapi/pkg/types"
	wire "github.com/bookingcom/carbonapi/pkg/types/encoding/carbonapi_v2"
	"github.com/dgryski/go-expirecache"
	"go.uber.org/zap"
)

type perfCountingFindCache struct {
	fixedFindCache
	reads int
}

func (cached *perfCountingFindCache) Get(key string) ([]byte, error) {
	cached.reads++
	return cached.fixedFindCache.Get(key)
}

// spec: Graphite render preflight makes one find cache lookup only when both the configuration and request allow it, and zero otherwise.
func TestPerfRenderGlobFindCacheOptIn(t *testing.T) {
	const target = "metric.*"
	expression, _, err := parser.ParseExpr(target)
	if err != nil {
		t.Fatal(err)
	}
	response := perfFindResponse(t, target)
	for _, test := range []struct {
		name    string
		enable  bool
		request bool
		reads   int
		finds   int64
	}{
		{name: "default", request: true, finds: 1},
		{name: "opted-in", enable: true, request: true, reads: 1},
		{name: "noCache", enable: true, finds: 1},
		{name: "both-off", finds: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := cfg.DefaultAPIConfig()
				if test.enable {
					config.EnableCacheForRenderResolveGlobs = true
				}
				cached := &perfCountingFindCache{fixedFindCache: fixedFindCache{response: response}}
				app := &App{config: config, ms: newPrometheusMetrics(config), fastQ: make(chan *RenderReq, 1),
					findCache: cached, TopLevelDomainCache: expirecache.New(0), ZipperMetrics: NewZipperPrometheusMetrics(cfg.DefaultZipperConfig())}
				var accessLog carbonapipb.AccessLogDetails
				done := make(chan struct{})
				go func() {
					defer close(done)
					metrics := make(map[parser.MetricRequest][]*exprtypes.MetricData)
					partial := false
					_, _ = app.getTargetData(t.Context(), target, expression, metrics, test.request, 1, 4, &accessLog, zap.NewNop(), &partial)
				}()
				select {
				case req := <-app.fastQ:
					req.Results <- RenderResponse{error: types.ErrMetricsNotFound}
				case <-done:
					t.Fatal("preflight did not dispatch a render")
				}
				<-done
				if cached.reads != test.reads || accessLog.ZipperRequests != test.finds {
					t.Fatalf("preflight made %d cache lookups and %d upstream finds, want %d and %d",
						cached.reads, accessLog.ZipperRequests, test.reads, test.finds)
				}
			})
		})
	}
}

func perfFindResponse(t *testing.T, query string) []byte {
	t.Helper()
	response, err := wire.FindEncoder(types.Matches{Name: query, Matches: []types.Match{{Path: "metric.first", IsLeaf: true}}})
	if err != nil {
		t.Fatal(err)
	}
	return response
}

// spec: The public Graphite HTTP write deadline leaves time to send a response after the request deadline, and the internal listener allows at least 30 seconds for profiling.
func TestPerfHTTPWriteTimeouts(t *testing.T) {
	files := token.NewFileSet()
	app, err := goparser.ParseFile(files, "app.go", nil, goparser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var timeouts []string
	ast.Inspect(app, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		function, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || function.Sel.Name != "Serve" {
			return true
		}
		packageName, ok := function.X.(*ast.Ident)
		if !ok || packageName.Name != "gracehttp" {
			return true
		}
		for _, arg := range call.Args {
			address, ok := arg.(*ast.UnaryExpr)
			if !ok || address.Op != token.AND {
				continue
			}
			server, ok := address.X.(*ast.CompositeLit)
			if !ok {
				continue
			}
			for _, field := range server.Elts {
				setting, ok := field.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				key, ok := setting.Key.(*ast.Ident)
				if !ok || key.Name != "WriteTimeout" {
					continue
				}
				var raw bytes.Buffer
				if err := format.Node(&raw, files, setting.Value); err != nil {
					t.Fatal(err)
				}
				timeouts = append(timeouts, raw.String())
			}
		}
		return false
	})
	if len(timeouts) != 2 {
		t.Fatalf("found %d write deadlines, want one each for the public and profiling listeners", len(timeouts))
	}
	for _, global := range []time.Duration{time.Second, cfg.DefaultAPIConfig().Timeouts.Global, time.Minute} {
		if got := perfWriteTimeout(t, timeouts[0], global); got <= global {
			t.Errorf("public write deadline = %v for a %v request deadline, want write deadline to outlast the request", got, global)
		}
	}
	if got := perfWriteTimeout(t, timeouts[1], cfg.DefaultAPIConfig().Timeouts.Global); got < 30*time.Second {
		t.Errorf("profiling write deadline = %v, want at least 30s", got)
	}
}

func perfWriteTimeout(t *testing.T, expression string, global time.Duration) time.Duration {
	t.Helper()
	file := token.NewFileSet()
	bindings := gotypes.NewPackage("deadlines", "deadlines")
	clock := gotypes.NewPackage("time", "time")
	for name, duration := range map[string]time.Duration{"Millisecond": time.Millisecond, "Second": time.Second, "Minute": time.Minute} {
		clock.Scope().Insert(gotypes.NewConst(token.NoPos, clock, name, gotypes.Typ[gotypes.Int64], constant.MakeInt64(int64(duration))))
	}
	clock.MarkComplete()
	bindings.Scope().Insert(gotypes.NewPkgName(token.NoPos, bindings, "time", clock))
	bindings.Scope().Insert(gotypes.NewConst(token.NoPos, bindings, "requestDeadline", gotypes.Typ[gotypes.Int64], constant.MakeInt64(int64(global))))
	value, err := gotypes.Eval(file, bindings, token.NoPos, strings.ReplaceAll(expression, "app.config.Timeouts.Global", "requestDeadline"))
	if err != nil || value.Value == nil {
		t.Fatalf("cannot evaluate write deadline %q: %v", expression, err)
	}
	duration, ok := constant.Int64Val(constant.ToInt(value.Value))
	if !ok {
		t.Fatalf("write deadline %q does not fit in a duration", expression)
	}
	return time.Duration(duration)
}

// spec: A public Graphite Find response uses one gzip encoding when requested and zero without compression negotiation.
func TestPerfFindResponseCompressionNegotiation(t *testing.T) {
	const path = "/metrics/find?query=metric.*&format=protobuf"
	logger := zap.NewNop()
	config := cfg.DefaultAPIConfig()
	app := &App{config: config, ms: newPrometheusMetrics(config), requestBlocker: blocker.NewRequestBlocker("", 0, logger),
		findCache: fixedFindCache{response: perfFindResponse(t, "metric.*")}}
	handler := initHandlers(app, logger)
	request := func(encoding string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if encoding != "" {
			req.Header.Set("Accept-Encoding", encoding)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		if recorder.Code != http.StatusOK || recorder.Body.Len() == 0 {
			t.Fatalf("Find with %q returned status %d and %d bytes", encoding, recorder.Code, recorder.Body.Len())
		}
		return recorder
	}
	plain, compressed := request(""), request("gzip")
	if got := plain.Header().Values("Content-Encoding"); len(got) != 0 {
		t.Fatalf("unnegotiated Find encodings = %v, want none", got)
	}
	if got := compressed.Header().Values("Content-Encoding"); !slices.Equal(got, []string{"gzip"}) {
		t.Fatalf("negotiated Find encodings = %v, want one gzip", got)
	}
	reader, err := gzip.NewReader(compressed.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	decoded, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(decoded, plain.Body.Bytes()) {
		t.Fatalf("one gzip decode did not recover the uncompressed Find body: %v", err)
	}
}
