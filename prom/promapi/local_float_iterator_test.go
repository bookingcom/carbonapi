package promapi

import (
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestLocalFloatIteratorMatchesListIterator(t *testing.T) {
	points := []prom.SelectSample{
		{Timestamp: -100, Value: math.Copysign(0, -1), StartTimestamp: -200},
		{Timestamp: 0, Value: math.Float64frombits(0x7ff0000000000002)},
		{Timestamp: 400, Value: 23},
	}
	raw := &series{samples: materializeFloats(nil, points)}
	local := &series{localFloats: points}
	check := func(want, got chunkenc.Iterator) {
		t.Helper()
		for _, ts := range []int64{-101, -100, -1, 0, -3, 10, 400, 401, 0} {
			state := want.Seek(ts)
			if actual := got.Seek(ts); actual != state {
				t.Fatalf("seek %d = %s, expected %s", ts, actual, state)
			}
			if state == chunkenc.ValNone {
				continue
			}
			wantT, wantV := want.At()
			gotT, gotV := got.At()
			if gotT != wantT || got.AtT() != want.AtT() || got.AtST() != want.AtST() ||
				math.Float64bits(gotV) != math.Float64bits(wantV) {
				t.Fatalf("seek %d: got (%d, %x), expected (%d, %x)", ts, gotT, math.Float64bits(gotV), wantT, math.Float64bits(wantV))
			}
		}
	}
	got := local.Iterator(nil)
	want := raw.Iterator(nil)
	check(want, got)
	check(raw.Iterator(want), local.Iterator(got))

	// A repeated label set keeps the earlier value at the same timestamp.
	merged := mergeSamples(materializeFloats(nil, points),
		[]promwire.Sample{{Timestamp: 0, Value: 8}, {Timestamp: 1, Value: 9}})
	if len(merged) != 4 || math.Float64bits(merged[1].Value) != math.Float64bits(points[1].Value) ||
		merged[2].Timestamp != 1 || merged[2].Value != 9 {
		t.Fatalf("mixed representation merge: %+v", merged)
	}
}

// spec: The strict range evaluator probes the ordered float cursor once per eligible local selector.
func TestPerfInstantFloatCursorDifferential(t *testing.T) {
	points := []prom.SelectSample{
		{Timestamp: -2000, Value: math.Copysign(0, -1)},
		{Timestamp: 2500, Value: 3},
		{Timestamp: 3000, Value: math.Float64frombits(value.StaleNaN)},
		{Timestamp: 11000, Value: 5},
		{Timestamp: 14500, Value: 4},
	}
	hist := prompb.FromFloatHistogram(1000, &histogram.FloatHistogram{Count: 1, Sum: 1, ZeroCount: 1})
	mixed := slices.Insert(materializeFloats(nil, points), 1, promwire.Sample{Timestamp: 1000, Histogram: &hist})

	for _, tc := range []struct {
		name      string
		local     []prom.SelectSample
		wire      []promwire.Sample
		step      time.Duration
		want      string
		wantProbe int
	}{
		{"lookback edges, stale marker and gaps", points, nil, time.Second,
			`"values":[[-2,"-0"],[-1,"-0"],[0,"-0"],[1,"-0"],[11,"5"],[12,"5"],[13,"5"],[14,"5"],[15,"4"],[16,"4"],[17,"4"],[18,"4"]]`, 1},
		{"step exceeds lookback", points, nil, 5 * time.Second, `"values":[[12,"5"],[17,"4"]]`, 1},
		{"duplicate timestamp", slices.Insert(slices.Clone(points), 4, prom.SelectSample{Timestamp: 11000, Value: 7}),
			nil, time.Second, `[11,"5"],[12,"7"]`, 1},
		{"mixed histogram", nil, mixed, time.Second, `"histograms":[[1,`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type capture struct {
				code  int
				body  string
				stats any
			}
			input := &cursorTestSeries{series: &series{
				labels:  labels.FromStrings(labels.MetricName, "demo_cursor"),
				samples: tc.wire, localFloats: tc.local,
			}}
			store := &storage.MockQueryable{MockQuerier: &storage.MockQuerier{
				SelectMockFunction: func(bool, *storage.SelectHints, ...*labels.Matcher) storage.SeriesSet {
					return &cursorTestSet{SeriesSet: storage.EmptySeriesSet(), input: input}
				},
			}}
			run := func(disable bool) capture {
				t.Helper()
				engine := promql.NewEngine(promql.EngineOpts{
					MaxSamples: 10000, Timeout: time.Second, LookbackDelta: 4 * time.Second,
					StrictCompatibility: true, DisableRangeFastPaths: disable, EnablePerStepStats: true,
				})
				opts := promql.NewPrometheusQueryOpts(true, 0)
				ctx := t.Context()
				q, err := engine.NewRangeQuery(ctx, store, opts, "demo_cursor", time.Unix(-3, 0), time.Unix(19, 0), tc.step)
				if err != nil {
					t.Fatal(err)
				}
				defer q.Close()
				w := httptest.NewRecorder()
				new(API).writeQueryResult(w, q.Exec(ctx), "demo_cursor", 0, queryJSON, false, true, strictAnnotationExpr(q))
				return capture{w.Code, w.Body.String(), q.Stats().Samples}
			}
			want, got := run(true), run(false)
			if want.code != http.StatusOK || !strings.Contains(want.body, tc.want) {
				t.Fatalf("memoized selector returned %d %s, expected %s", want.code, want.body, tc.want)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("cursor returned %+v, want %+v", got, want)
			}
			if input.probes != tc.wantProbe {
				t.Fatalf("ordered capability probed %d times, want %d", input.probes, tc.wantProbe)
			}
		})
	}
}
