package promapi

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/prompb"
)

func TestRetentionQueryWindow(t *testing.T) {
	a, err := newWithBackends([]string{"short", "unlimited"}, 24*time.Hour, DiscoveryOptions{}, QueryLimits{}, FrontendOptions{}, func() ([]backend, error) {
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	const empty = `{"status":"success","data":{"resultType":"matrix","result":[]}}`
	cutoff := time.UnixMilli(1234)
	for _, tc := range []struct {
		name, query, want string
		ranged            bool
		cutoff            time.Time
	}{
		{"expired instant", "time=1.233&query=vector(1)", empty, false, cutoff},
		{"instant equality", "time=1.234&query=vector(1)", `"value":[1.234,"1"]`, false, cutoff},
		{"disabled instant", "time=1.233&query=vector(1)", `"value":[1.233,"1"]`, false, time.Time{}},
		{"expired range", "start=1&end=1.233&step=0.1&query=vector(1)", empty, true, cutoff},
		{"range equality", "start=1&end=1.234&step=0.1&query=vector(1)", `"values":[[1.234,"1"]]`, true, cutoff},
		{"crossing grid", "start=1&end=1.46&step=0.1&query=vector(1)", `"values":[[1.234,"1"],[1.334,"1"],[1.434,"1"]]`, true, cutoff},
		{"crossing evaluation times", "start=1&end=1.46&step=0.1&query=" + url.QueryEscape("vector(time())"), `"values":[[1.234,"1.234"],[1.334,"1.334"],[1.434,"1.434"]]`, true, cutoff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/?"+tc.query, nil)
			if err := r.ParseForm(); err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			query := a.queryInstant
			if tc.ranged {
				query = a.evaluateRange
			}
			query(w, r, queryable{tenant: "short"}, true, tc.cutoff)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), tc.want) {
				t.Fatalf("got %d %s, expected %s", w.Code, w.Body, tc.want)
			}
		})
	}
}

func TestRetentionFrontendTenantScope(t *testing.T) {
	a, err := newWithBackends([]string{"one", "two", "unlimited"}, 0, DiscoveryOptions{}, QueryLimits{}, FrontendOptions{
		RetentionPeriods: map[string]time.Duration{"one": time.Hour, "two": 2 * time.Hour, "unlimited": 0},
	}, func() ([]backend, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	a.RegisterQueries(mux, "")
	a.RegisterDiscovery(mux, "")
	for _, tc := range []struct {
		tenant, route, want string
	}{
		{"one", "/prometheus/api/v1/query", `"resultType":"matrix","result":[]`},
		{"two", "/prometheus/api/v1/query", `"resultType":"matrix","result":[]`},
		{"unlimited", "/prometheus/api/v1/query", `"resultType":"vector"`},
		{"one", "/api/v1/query", `"resultType":"vector"`},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.route+"?query=vector(1)&time=1", nil)
		r.Header.Set(TenantHeader, tc.tenant)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("%s %s got %d %s", tc.tenant, tc.route, w.Code, w.Body)
		}
	}
	now := time.Now()
	got := a.retentionCutoff(true, "one|two|unlimited", []string{"one", "two", "unlimited"})
	if got.Before(now.Add(-2*time.Hour-time.Millisecond)) || got.After(time.Now().Add(-2*time.Hour)) {
		t.Fatalf("federation chose cutoff %v, now %v", got, now)
	}
}

func TestRetentionRemoteReadWindow(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start, end int64
		hints      *prompb.ReadHints
		wantStart  int64
		wantHints  *prompb.ReadHints
	}{
		{"fully expired passes through", 10, 19, &prompb.ReadHints{StartMs: 1, EndMs: 50}, 10, &prompb.ReadHints{StartMs: 1, EndMs: 50}},
		{"end equality clamps", 10, 20, nil, 20, nil},
		{"clamp hints", 10, 30, &prompb.ReadHints{StartMs: 1, EndMs: 50}, 20, &prompb.ReadHints{StartMs: 20, EndMs: 30}},
		{"keep narrower hints", 10, 30, &prompb.ReadHints{StartMs: 21, EndMs: 23}, 20, &prompb.ReadHints{StartMs: 21, EndMs: 23}},
		{"start equality leaves hints", 20, 30, &prompb.ReadHints{StartMs: 1, EndMs: 50}, 20, &prompb.ReadHints{StartMs: 1, EndMs: 50}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := &prompb.Query{StartTimestampMs: tc.start, EndTimestampMs: tc.end, Hints: tc.hints}
			clampRemoteRead(query, 20)
			if query.StartTimestampMs != tc.wantStart || query.EndTimestampMs != tc.end ||
				query.Hints.GetStartMs() != tc.wantHints.GetStartMs() || query.Hints.GetEndMs() != tc.wantHints.GetEndMs() {
				t.Fatalf("got %v, want start %d, end %d, hints %v", query, tc.wantStart, tc.end, tc.wantHints)
			}
		})
	}
}
