package carbonapi

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/backend"
	bnet "github.com/bookingcom/carbonapi/pkg/backend/net"
	"github.com/bookingcom/carbonapi/pkg/carbonapipb"
	"github.com/bookingcom/carbonapi/pkg/types"
	"go.uber.org/zap"
)

func TestDialTimeoutNotFound(t *testing.T) {
	const target = "a.b.c"
	peer := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(peer.Close)

	for _, tc := range []struct {
		name, cluster string
		postWrite     bool
	}{
		{name: "same_cluster", cluster: "replicated"},
		{name: "unreachable_cluster", cluster: "other"},
		{name: "post_write_timeout", cluster: "other", postWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Cover fan-in without making the separate-cluster case wait for
			// the retry window that already applies to refused connections.
			policy := backend.ConnectRetry{}
			if tc.name == "same_cluster" || tc.postWrite {
				policy = backend.ConnectRetry{Window: 20 * time.Millisecond, InitialDelay: time.Millisecond}
			}
			backend.SetConnectRetry(policy)
			t.Cleanup(func() { backend.SetConnectRetry(backend.ConnectRetry{}) })

			var dials, requests atomic.Int32
			addr := "http://unreachable.invalid"
			tr := &http.Transport{}
			t.Cleanup(tr.CloseIdleConnections)
			if tc.postWrite {
				slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					<-r.Context().Done()
				}))
				t.Cleanup(slow.Close)
				addr = slow.URL
				tr.ResponseHeaderTimeout = 30 * time.Millisecond
			} else {
				tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
					dials.Add(1)
					ctx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
					defer cancel()
					<-ctx.Done()
					return nil, &net.OpError{Op: "dial", Net: network, Err: ctx.Err()}
				}
			}

			failing, err := bnet.New(bnet.Config{Address: addr, Cluster: tc.cluster, DC: "first", Client: &http.Client{Transport: tr}})
			if err != nil {
				t.Fatal(err)
			}
			missing, err := bnet.New(bnet.Config{Address: peer.URL, Cluster: "replicated", DC: "second", Client: peer.Client()})
			if err != nil {
				t.Fatal(err)
			}
			app := partialRenderAppOf(t, failing, missing)
			lg := zap.NewNop()
			wantRender, wantFind, wantInfo := http.StatusOK, http.StatusOK, http.StatusNotFound
			if tc.postWrite {
				wantRender, wantFind, wantInfo = http.StatusInternalServerError, http.StatusUnprocessableEntity, http.StatusInternalServerError
			}
			t.Run("render", func(t *testing.T) {
				w := partialRenderRequest(app, target)
				if w.Code != wantRender || (!tc.postWrite && w.Body.String() != "[]") {
					t.Fatalf("HTTP %d, want %d: %s", w.Code, wantRender, w.Body.String())
				}
			})
			t.Run("grouped_render", func(t *testing.T) {
				const from, until = 1794392400, 1794393000
				replies := sendGroupedRenderRequests(app, t.Context(), []string{target}, from, until, &carbonapipb.AccessLogDetails{}, lg)
				var notFound types.ErrNotFound
				if err := replies[0].error; err == nil || errors.As(err, &notFound) == tc.postWrite {
					t.Fatalf("error %v, want not-found=%t", err, !tc.postWrite)
				}
			})
			t.Run("find", func(t *testing.T) {
				w := httptest.NewRecorder()
				app.findHandler(w, httptest.NewRequest(http.MethodGet, "/metrics/find?format=json&query="+target, nil), lg)
				if w.Code != wantFind || (!tc.postWrite && w.Body.String() != "[]") {
					t.Fatalf("HTTP %d, want %d: %s", w.Code, wantFind, w.Body.String())
				}
			})
			t.Run("info", func(t *testing.T) {
				w := httptest.NewRecorder()
				app.infoHandler(w, httptest.NewRequest(http.MethodGet, "/info?format=json&target="+target, nil), lg)
				if w.Code != wantInfo {
					t.Fatalf("HTTP %d, want %d: %s", w.Code, wantInfo, w.Body.String())
				}
			})
			if tc.postWrite {
				if got := requests.Load(); got != 4 {
					t.Errorf("slow store received %d requests, want 4", got)
				}
			} else if got := dials.Load(); got != 4 {
				t.Errorf("store received %d dial attempts, want 4", got)
			}
		})
	}
}
