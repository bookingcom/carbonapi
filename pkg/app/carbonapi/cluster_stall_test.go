package carbonapi

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/backend"
	bnet "github.com/bookingcom/carbonapi/pkg/backend/net"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/tldcache"
	"go.uber.org/zap"
)

// A cold path-cache lookup for a shared prefix must not wait for the retry
// window of an unrelated cluster once the requested literal series is present.
func TestRenderAllStoresRefusedOtherCluster(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped_%t", grouped), func(t *testing.T) {
			backend.SetConnectRetry(backend.ConnectRetry{Window: 10 * time.Second})
			t.Cleanup(func() { backend.SetConnectRetry(backend.ConnectRetry{}) })
			const path = "shared.probe.other.value"
			healthy := &partialRenderBackend{path: path, cluster: "healthy", dc: "zone1"}
			// Contains must miss so both clusters participate in discovery.
			app := partialRenderAppOf(t, &coldPathStore{healthy})
			for i := range 3 {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				address := listener.Addr().String()
				if err := listener.Close(); err != nil {
					t.Fatal(err)
				}
				impl, err := bnet.New(bnet.Config{Address: address, Cluster: "unavailable", DC: fmt.Sprintf("zone%d", i), Timeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				app.Backends = append(app.Backends, backend.NewBackend(impl, 32, 16,
					app.ZipperMetrics.BackendRequestsInQueue, app.ZipperMetrics.BackendSemaphoreSaturation,
					app.ZipperMetrics.BackendTimeInQSec, app.ZipperMetrics.BackendEnqueuedRequests,
					app.ms.BackendDuration.MustCurryWith(map[string]string{"dc": "test", "cluster": "test"})))
			}
			app.TopLevelDomainPrefixes = tldcache.InitTLDPrefixes(zap.NewNop(), []string{"shared"})
			app.NotFoundWhenTLDCacheMiss = true
			members := make([]*backend.Backend, len(app.Backends))
			for i := range app.Backends {
				members[i] = &app.Backends[i]
			}
			app.TopLevelDomainCache.Set("tlds", map[string][]*backend.Backend{"shared.probe": members}, 0, 60)
			start := time.Now()
			if grouped {
				replies := sendGroupedRenderRequests(app, context.Background(), []string{path}, 1794392400, 1794393000, &carbonapipb.AccessLogDetails{}, zap.NewNop())
				if len(replies[0].data) != 1 || replies[0].error != nil {
					t.Fatalf("reply: %+v", replies[0])
				}
			} else {
				// Longer than the retry window: measure the retry delay itself.
				app.config.Timeouts.Global = 15 * time.Second
				w := partialRenderRequest(app, path)
				if w.Code != http.StatusOK {
					t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
				}
				assertPartialRenderValue(t, w, 99)
			}
			elapsed := time.Since(start)
			t.Logf("unrelated literal render with 10s retry window: %v", elapsed)
			if elapsed > time.Second {
				t.Fatalf("unrelated render waited %v for a refused cluster", elapsed)
			}
		})
	}
}

type coldPathStore struct{ *partialRenderBackend }

func (*coldPathStore) Contains([]string) bool { return false }
