package promapi

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
)

func TestStrictFrontendRangeGrid(t *testing.T) {
	const day = int64(24 * time.Hour / time.Millisecond)
	for _, tc := range []struct {
		name             string
		start, end, step int64
		want             []rangeSplit
	}{
		{"one extent", day + 1000, day + 1250, 1000, []rangeSplit{{day + 1000, day + 1250}}},
		{"unaligned grid", day - 90000, day + 95000, 40000, []rangeSplit{{day - 90000, day - 10000}, {day + 30000, day + 95000}}},
		{"fold exactly five minutes", day - 600000, day, 300000, []rangeSplit{{day - 600000, day}}},
		{"keep singleton above five minutes", day - 600002, day, 300001, []rangeSplit{{day - 600002, day - 300001}, {day, day}}},
		{"fractional tail with a point", day - 30000, day + 1, 30000, []rangeSplit{{day - 30000, day - 30000}, {day, day + 1}}},
		{"crossing without another point", day - 10000, day + 10000, 30000, []rangeSplit{{day - 10000, day - 10000}}},
		{"negative epoch", -day - 600000, 2 * day, 600000, []rangeSplit{{-day - 600000, -600000}, {0, day - 600000}, {day, 2*day - 600000}, {2 * day, 2 * day}}},
		{"step skips a day", hourMS(23), hourMS(123), hourMS(50), []rangeSplit{{hourMS(23), hourMS(23)}, {hourMS(73), hourMS(73)}, {hourMS(123), hourMS(123)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := frontendRangeSplits(tc.start, tc.end, tc.step, day); !slices.Equal(got, tc.want) {
				t.Fatalf("parts %v, want %v", got, tc.want)
			}
		})
	}
}

func hourMS(hours int64) int64 { return hours * int64(time.Hour/time.Millisecond) }

func TestStrictFrontendRangeClasses(t *testing.T) {
	const day = 86400000
	var points, histograms []promwire.Sample
	for ts := int64(day - 360000); ts <= day+120000; ts += 15000 {
		value := float64(len(points) + 1)
		points = append(points, promwire.Sample{Timestamp: ts, Value: value})
		h := prompb.FromFloatHistogram(ts, &histogram.FloatHistogram{Count: value, Sum: value, ZeroCount: value})
		histograms = append(histograms, promwire.Sample{Timestamp: ts, Histogram: &h})
	}
	label := []promwire.Label{{Name: "room", Value: "west"}}
	data := []engineFixtureSeries{
		{"split_left", label, points},
		{"split_right", label, points},
		{"split_histogram", label, histograms},
	}
	store := newStrictSplitStore(t, data, nil)
	whole := store.api(t, 48*time.Hour, QueryLimits{})
	split := store.api(t, 24*time.Hour, QueryLimits{})
	vector := []rangeSplit{{86040001, 86370000}, {86100001, 86460000}}
	rate := []rangeSplit{{86280001, 86370000}, {86340001, 86460000}}
	endAnchor := []rangeSplit{{86160001, 86460000}, {86160001, 86460000}}
	startAnchor := []rangeSplit{{86040001, 86340000}, {86040001, 86340000}}
	for _, tc := range []struct {
		name, query string
		windows     map[string][]rangeSplit
		contains    string
	}{
		{"selector", "split_left", map[string][]rangeSplit{"split_left": vector}, ""},
		{"range function", "rate(split_left[1m])", map[string][]rangeSplit{"split_left": rate}, `"infos":["PromQL info:`},
		{"aggregation", "sum by (room) (rate(split_left[1m]))", map[string][]rangeSplit{"split_left": rate}, ""},
		{"join", "split_left * on (room) group_left() split_right", map[string][]rangeSplit{"split_left": vector, "split_right": vector}, ""},
		{"set operation", "(split_left and on (room) split_right)", map[string][]rangeSplit{"split_left": vector, "split_right": vector}, ""},
		{"subquery", "max_over_time(split_left[1m:30s])", map[string][]rangeSplit{"split_left": {{85980001, 86370000}, {86040001, 86460000}}}, ""},
		{"selector start", "split_left @ start()", map[string][]rangeSplit{"split_left": startAnchor}, ""},
		{"selector end", "split_left @ end()", map[string][]rangeSplit{"split_left": endAnchor}, ""},
		{"selector absolute", "split_left @ 86460", map[string][]rangeSplit{"split_left": endAnchor}, ""},
		{"subquery end", "max_over_time(split_left[1m:30s] @ end())", map[string][]rangeSplit{"split_left": {{86100001, 86460000}, {86100001, 86460000}}}, ""},
		{"range function start", "sum_over_time(split_left[1m] @ start())", map[string][]rangeSplit{"split_left": {{86280001, 86340000}, {86280001, 86340000}}}, ""},
		{"offset", "split_left offset -30s", map[string][]rangeSplit{"split_left": {{86070001, 86400000}, {86130001, 86490000}}}, ""},
		{"step duration", "sum_over_time(split_left[2 * step()])", map[string][]rangeSplit{"split_left": rate}, ""},
		{"native histogram", "split_histogram", map[string][]rangeSplit{"split_histogram": vector}, `"histograms":[`},
		{"native histogram info", "topk(1, split_histogram) or split_right", map[string][]rangeSplit{"split_histogram": vector, "split_right": vector}, `"infos":["PromQL info:`},
		{"annotation after relative modifier", "split_left @ start() or topk(1, split_histogram)", map[string][]rangeSplit{"split_left": startAnchor, "split_histogram": vector}, `"infos":["PromQL info:`},
		{"scalar", "time()", nil, `[86400,"86400"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := strictSplitRequest(t, whole, tc.query, "86340", "86460", "30")
			store.take()
			got := strictSplitRequest(t, split, tc.query, "86340", "86460", "30")
			if got.Code != 200 || want.Code != got.Code || got.Body.String() != want.Body.String() || strings.Contains(got.Body.String(), `"result":[]`) {
				t.Fatalf("split %d %s\nwhole %d %s", got.Code, got.Body, want.Code, want.Body)
			}
			if !strings.Contains(got.Body.String(), tc.contains) {
				t.Fatalf("body missing %q: %s", tc.contains, got.Body)
			}
			if windows := store.take(); !reflect.DeepEqual(windows, tc.windows) {
				t.Fatalf("Select windows %v, want %v", windows, tc.windows)
			}
		})
	}
	t.Run("single extent annotation positions", func(t *testing.T) {
		want := strictSplitRequest(t, whole, "split_left @ 86340 or topk(1, split_histogram)", "86340", "86370", "30")
		got := strictSplitRequest(t, split, "split_left @ start() or topk(1, split_histogram)", "86340", "86370", "30")
		if got.Code != 200 || got.Code != want.Code || got.Body.String() != want.Body.String() ||
			!strings.Contains(got.Body.String(), `"infos":["PromQL info:`) {
			t.Fatalf("relative %d %s\nabsolute %d %s", got.Code, got.Body, want.Code, want.Body)
		}
	})
}

// spec: A strict frontend range crossing one daily boundary applies its fetch budget separately to both extents.
func TestPerfStrictFrontendRangeFetchBudget(t *testing.T) {
	data := []engineFixtureSeries{
		{"split_budget", []promwire.Label{{Name: "id", Value: "early"}}, []promwire.Sample{{Timestamp: 85200000, Value: 12}}},
		{"split_budget", []promwire.Label{{Name: "id", Value: "late"}}, []promwire.Sample{{Timestamp: 87000000, Value: 34}}},
	}
	const query = "sum(split_budget)"
	request := func(h http.Handler) *httptest.ResponseRecorder {
		return strictSplitRequest(t, h, query, "85200", "87600", "600")
	}
	unlimited := newStrictSplitStore(t, data, nil)
	want := request(unlimited.api(t, 0, QueryLimits{}))
	if want.Code != 200 || !strings.Contains(want.Body.String(), `[87000,"34"]`) {
		t.Fatalf("fixture whole evaluation: %d %s", want.Code, want.Body)
	}
	for _, tc := range []struct {
		name       string
		lateChunks int
		wantStatus int
	}{
		{"combined over cap", 600000, 200},
		{"one extent over cap", 1000001, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newStrictSplitStore(t, data, func(window rangeSplit) bool {
				chunks := 0
				if window.start <= 85200000 && 85200000 <= window.end {
					chunks += 600000
				}
				if window.start <= 87000000 && 87000000 <= window.end {
					chunks += tc.lateChunks
				}
				return chunks > 1000000
			})
			limits := QueryLimits{MaxFetchedSeries: 1}
			whole := request(store.api(t, 0, limits))
			if sum := fmt.Sprintf("%x", sha256.Sum256(whole.Body.Bytes())); whole.Code != 422 || whole.Body.Len() != 558 ||
				sum != "c69c1e1e4c016190e7858ec09b7ae10ff4fed98b842c3155e40c1f62a53d51ac" {
				t.Fatalf("whole must return the archived refusal: %d %d %s: %s", whole.Code, whole.Body.Len(), sum, whole.Body)
			}
			store.take()
			got := request(store.api(t, 24*time.Hour, limits))
			wantBody := want.Body
			if tc.wantStatus != 200 {
				wantBody = whole.Body
			}
			if got.Code != tc.wantStatus || got.Body.String() != wantBody.String() {
				t.Fatalf("split %d %s, want %d %s", got.Code, got.Body, tc.wantStatus, wantBody)
			}
			wantWindows := []rangeSplit{{84900001, 85800000}, {86100001, 87600000}}
			if tc.wantStatus != 200 {
				// The backend transport retries the refusal within the same extent.
				wantWindows = append(wantWindows, wantWindows[1])
			}
			windows := store.take()["split_budget"]
			if tc.wantStatus != 200 && len(windows) == len(wantWindows)-1 {
				// A later refusal may cancel the first extent before its Select.
				wantWindows = wantWindows[1:]
			}
			if !slices.Equal(windows, wantWindows) {
				t.Fatalf("Select windows %v, want %v", windows, wantWindows)
			}
		})
	}
}

type strictSplitStore struct {
	transport schedulingTransport
	mu        sync.Mutex
	windows   map[string][]rangeSplit
}

func newStrictSplitStore(t *testing.T, data []engineFixtureSeries, refuse func(rangeSplit) bool) *strictSplitStore {
	t.Helper()
	store := &strictSplitStore{}
	store.transport = func(r *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		window, err := decodeFixtureWindow(raw)
		if err != nil {
			return nil, err
		}
		matchers, err := histogramFixtureMatchers(raw)
		if err != nil {
			return nil, err
		}
		for _, matcher := range matchers {
			if matcher.Name == labels.MetricName {
				store.mu.Lock()
				if store.windows == nil {
					store.windows = make(map[string][]rangeSplit)
				}
				store.windows[matcher.Value] = append(store.windows[matcher.Value], window)
				store.mu.Unlock()
			}
		}
		if refuse != nil && refuse(window) {
			return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(
				"per-tenant limit exceeded: max_fetched_chunks_per_query (limit: 1000000)\n"))}, nil
		}
		return schedulingSelectResponse(encodeEngineFixture(data, raw, window)), nil
	}
	return store
}

func (s *strictSplitStore) api(t *testing.T, split time.Duration, limits QueryLimits) http.Handler {
	t.Helper()
	api, err := NewWithBackendTransport("http://sealed.example", s.transport, []string{"demo"}, split,
		DiscoveryOptions{}, limits, FrontendOptions{Engine: "strict"})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterQueries(mux, "")
	return mux
}

func (s *strictSplitStore) take() map[string][]rangeSplit {
	s.mu.Lock()
	defer s.mu.Unlock()
	windows := s.windows
	s.windows = nil
	for _, parts := range windows {
		slices.SortFunc(parts, func(a, b rangeSplit) int {
			return cmp.Or(cmp.Compare(a.start, b.start), cmp.Compare(a.end, b.end))
		})
	}
	return windows
}

func strictSplitRequest(t *testing.T, h http.Handler, query, start, end, step string) *httptest.ResponseRecorder {
	t.Helper()
	form := url.Values{"query": {query}, "start": {start}, "end": {end}, "step": {step}}
	req := httptest.NewRequest(http.MethodPost, "/prometheus/api/v1/query_range", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set(TenantHeader, "demo")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}
