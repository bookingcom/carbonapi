package promapi

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// spec: One refused strict range extent cancels its blocked peer and surfaces the refusal instead of the request timeout.
func TestPerfStrictFrontendRangeLaterRefusalCancelsBlockedExtent(t *testing.T) {
	const day = 86400000
	earlyStarted := make(chan struct{})
	var markEarly sync.Once
	transport := schedulingTransport(func(r *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		window, err := decodeFixtureWindow(raw)
		if err != nil {
			return nil, err
		}
		if window.end < day {
			markEarly.Do(func() { close(earlyStarted) })
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		select {
		case <-earlyStarted:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(
			"per-tenant limit exceeded: max_fetched_chunks_per_query (limit: 1000000)\n"))}, nil
	})
	api, err := NewWithBackendTransport("http://sealed.example", transport, []string{"demo"}, 24*time.Hour,
		DiscoveryOptions{}, QueryLimits{MaxFetchedSeries: 1}, FrontendOptions{Engine: "strict"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	form := url.Values{"query": {"sum(split_budget)"}, "start": {"85200"}, "end": {"87600"}, "step": {"600"}}
	req := httptest.NewRequest(http.MethodPost, "/prometheus/api/v1/query_range", strings.NewReader(form.Encode())).WithContext(ctx)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set(TenantHeader, "demo")
	mux := http.NewServeMux()
	api.RegisterQueries(mux, "")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "limit: 1000000 chunks") {
		t.Fatalf("got HTTP %d %s, want the later extent's HTTP 422 chunk refusal", rec.Code, rec.Body)
	}
}
