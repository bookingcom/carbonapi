package carbonapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/backend"
	backendnet "github.com/bookingcom/carbonapi/pkg/backend/net"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/types"
	"go.uber.org/zap"
)

type restartRoundTripper struct {
	transport       http.RoundTripper
	failure         error
	armed           atomic.Bool
	once            sync.Once
	entered, resume chan struct{}
}

func (r *restartRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if r.armed.Load() {
		r.once.Do(func() { close(r.entered); <-r.resume })
	}
	if r.armed.Load() && r.failure != nil {
		return nil, r.failure
	}
	return r.transport.RoundTrip(req)
}

// Discovery remembers only A; B holds the same data but was omitted by the
// routing cache. A's listener disappears after the render has started.
func TestRenderCachedReplicaRefusesMidRequest(t *testing.T) {
	for _, failure := range []struct {
		name string
		err  error
	}{{"refused", nil}, {"reset", syscall.ECONNRESET}, {"timeout", context.DeadlineExceeded}} {
		for _, tld := range []bool{false, true} {
			for _, grouped := range []bool{false, true} {
				name := failure.name + "/" + map[bool]string{false: "path", true: "tld"}[tld] + "/" + map[bool]string{false: "ordinary", true: "grouped"}[grouped]
				t.Run(name, func(t *testing.T) {
					backend.SetConnectRetry(backend.ConnectRetry{Window: 20 * time.Millisecond, InitialDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})
					t.Cleanup(func() { backend.SetConnectRetry(backend.ConnectRetry{}) })
					a := httptest.NewServer(http.HandlerFunc(coalescingBody))
					defer a.Close()
					b := httptest.NewServer(http.HandlerFunc(coalescingBody))
					defer b.Close()
					tr := &restartRoundTripper{transport: a.Client().Transport, failure: failure.err, entered: make(chan struct{}), resume: make(chan struct{})}
					ai, err := backendnet.New(backendnet.Config{Address: a.URL, Cluster: "replicated", DC: "dc1", Client: &http.Client{Transport: tr}})
					if err != nil {
						t.Fatal(err)
					}
					bi, err := backendnet.New(backendnet.Config{Address: b.URL, Cluster: "replicated", DC: "dc2", Client: b.Client()})
					if err != nil {
						t.Fatal(err)
					}
					req := types.NewRenderRequest([]string{"example.metric"}, 1000000001, 1000000004)
					if _, err = ai.Render(context.Background(), req); err != nil {
						t.Fatal(err)
					}
					app := partialRenderAppOf(t, ai, bi)
					if tld {
						app.TopLevelDomainCache.Set("tlds", map[string][]*backend.Backend{"example": {&app.Backends[0]}}, 0, 300)
					}
					tr.armed.Store(true)
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					done := make(chan error, 1)
					go func() {
						if grouped {
							rs := sendGroupedRenderRequests(app, ctx, req.Targets, req.From, req.Until, &carbonapipb.AccessLogDetails{}, zap.NewNop())
							if rs[0].error != nil {
								done <- rs[0].error
								return
							}
							if len(rs[0].data) == 0 {
								done <- types.ErrMetricsNotFound
								return
							}
						} else {
							w := coalescingReceive(t, coalescingRequest(app, ctx, coalescingParams()))
							if w.Code != 200 || !strings.Contains(w.Body.String(), "example.metric") {
								done <- errors.New(w.Body.String())
								return
							}
						}
						done <- nil
					}()
					select {
					case <-tr.entered:
					case <-ctx.Done():
						t.Fatal("render never reached transport")
					}
					a.Close()
					close(tr.resume)
					if err := <-done; err != nil {
						t.Fatalf("healthy omitted replica did not recover refused connection: %v", err)
					}
					if ctx.Err() != nil {
						t.Fatal("fallback exceeded request deadline")
					}
				})
			}
		}
	}

}

// A cache miss is not evidence that an unavailable replica had no data.
// Failed rediscovery must retain the original required-fetch error.
func TestRenderFallbackDoesNotInventData(t *testing.T) {
	for _, tc := range []struct {
		name, cluster string
		err           error
	}{
		{"peer_not_found", "cx", types.ErrMetricsNotFound},
		{"peer_malformed", "cx", errors.New("malformed protobuf")},
		{"unrelated_data", "other", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &partialRenderBackend{path: "m.ok", cluster: "cx", dc: "a", err: &url.Error{Op: "Get", URL: "http://store/render", Err: syscall.ECONNREFUSED}}
			b := &partialRenderBackend{path: "m.ok", cluster: tc.cluster, dc: "b", err: tc.err}
			app := partialRenderApp(t, a, b)
			app.TopLevelDomainCache.Set("tlds", map[string][]*backend.Backend{"m": {&app.Backends[0]}}, 0, 300)
			w := partialRenderRequest(app, "m.ok")
			if w.Code != 500 {
				t.Fatalf("unanswered required fetch became HTTP %d: %s", w.Code, w.Body.String())
			}
		})
	}
}
