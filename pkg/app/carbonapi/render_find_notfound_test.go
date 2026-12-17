package carbonapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/cache"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/parser"
	"github.com/dgryski/go-expirecache"
	"go.uber.org/zap"
)

// A glob whose find answers "not found" must not be forwarded to the backends as a render request.
func TestGetRenderRequestsNoRenderWhenFindNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer server.Close()

	config := cfg.DefaultAPIConfig()
	config.ResolveGlobs = 1
	z := cfg.DefaultZipperConfig()
	z.Backends = []string{server.URL}
	z.ProtocolBackends = nil
	z.BackendsByCluster = nil
	z.BackendsByDC = nil
	z.BackendQueueSize = 256
	z.ConcurrencyLimitPerServer = 128
	app := &App{config: config, ZipperConfig: z, ms: newPrometheusMetrics(config), queryCache: cache.NullCache{}, findCache: cache.NullCache{}, TopLevelDomainCache: expirecache.New(0)}
	app.ZipperMetrics = NewZipperPrometheusMetrics(z)
	var err error
	app.Backends, err = InitBackends(z, app.ZipperMetrics, &app.ms, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := "bla.*.clusters.*.foo.active"
	renderRequests, err := app.getRenderRequests(ctx, parser.MetricRequest{Metric: target}, false, &carbonapipb.AccessLogDetails{}, zap.NewNop())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(renderRequests) != 0 {
		t.Fatalf("find answered not found but render requests were sent: %s", strings.Join(renderRequests, ","))
	}
}
