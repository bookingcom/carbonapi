package carbonapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestDirectRenderClientCancel(t *testing.T) {
	started := make(chan struct{})
	app := coalescingApp(t, func(w http.ResponseWriter, r *http.Request) { close(started); <-r.Context().Done() })
	params := coalescingParams()
	params.Set("noCache", "true")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	response := coalescingRequest(app, ctx, params)
	<-started
	cancel()
	if w := coalescingReceive(t, response); w.Code != 499 {
		t.Fatalf("direct cancel status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestDirectRenderStallingReplicaReturnsData(t *testing.T) {
	app := coalescingApp(t, func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	healthy := httptest.NewServer(http.HandlerFunc(coalescingBody))
	defer healthy.Close()
	z := app.ZipperConfig
	z.Backends = append(z.Backends, healthy.URL)
	var err error
	app.Backends, err = InitBackends(z, app.ZipperMetrics, &app.ms, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	params := coalescingParams()
	params.Set("noCache", "true")
	w := coalescingReceive(t, coalescingRequest(app, ctx, params))
	if w.Code != 200 || ctx.Err() != nil || !strings.Contains(w.Body.String(), "example.metric") {
		t.Fatalf("healthy replica render status=%d caller=%v body=%s", w.Code, ctx.Err(), w.Body.String())
	}
}
