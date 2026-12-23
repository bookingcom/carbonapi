package expr

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/bookingcom/carbonapi/pkg/expr/types"
	"github.com/bookingcom/carbonapi/pkg/parser"
)

// Query shapes that used to panic inside a function and fail the render with
// 500. Each now returns a ParseError (400) or a computed result.
func TestEvalArgumentEdgeCasesDoNotPanic(t *testing.T) {
	const day = 86400
	from, until := int32(10*day), int32(12*day)
	daily := types.MakeMetricData("app.requests.count", []float64{4, 5, 6, 5, 4, 5, 6, 5, 4}, day, 3*day)
	single := func(name string) []*types.MetricData {
		return []*types.MetricData{types.MakeMetricData(name, []float64{1, 2, 3}, 60, from)}
	}
	tests := []struct {
		target  string
		m       map[parser.MetricRequest][]*types.MetricData
		wantErr error
		series  int
	}{
		// Daily data leaves a one-point season.
		{"holtWintersConfidenceBands(app.requests.count)", map[parser.MetricRequest][]*types.MetricData{{"app.requests.count", from - 7*day, until}: {daily}}, nil, 2},
		{"holtWintersForecast(app.requests.count)", map[parser.MetricRequest][]*types.MetricData{{"app.requests.count", from - 7*day, until}: {daily}}, nil, 1},
		// A node index past the end of the series name.
		{"mapSeries(host1, 1)", map[parser.MetricRequest][]*types.MetricData{{"host1", from, until}: single("host1")}, parser.ErrInvalidArgumentValue, 0},
		{"reduceSeries(a.b, 'sumSeries', 5, 'b', 'c')", map[parser.MetricRequest][]*types.MetricData{{"a.b", from, until}: single("a.b")}, parser.ErrInvalidArgumentValue, 0},
		{"applyByNode(a, 6, 'sumSeries(%.x)')", map[parser.MetricRequest][]*types.MetricData{{"a", from, until}: single("a")}, parser.ErrInvalidArgumentValue, 0},
		// Missing second argument.
		{"movingSum(a)", map[parser.MetricRequest][]*types.MetricData{{"a", from, until}: single("a")}, parser.ErrMissingArgument, 0},
		{"movingMedian(a)", map[parser.MetricRequest][]*types.MetricData{{"a", from, until}: single("a")}, parser.ErrMissingArgument, 0},
		{"multiplySeriesLists(a)", map[parser.MetricRequest][]*types.MetricData{{"a", from, until}: single("a")}, parser.ErrMissingArgument, 0},
		{"movingAverage(a, -1)", map[parser.MetricRequest][]*types.MetricData{{"a", from, until}: single("a")}, parser.ErrInvalidArgumentValue, 0},
		// A window shorter than the step.
		{"movingMedian(a, '5min')", map[parser.MetricRequest][]*types.MetricData{{"a", from - 300, until}: {types.MakeMetricData("a", []float64{1, 2, 3}, 600, from)}}, nil, 1},
		// No series to count.
		{"hitcount(a, '1h')", map[parser.MetricRequest][]*types.MetricData{{"a", from, until}: {}}, nil, 0},
	}
	for _, tt := range tests {
		t.Run(tt.target, func(t *testing.T) {
			exp, _, err := parser.ParseExpr(tt.target)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			var got []*types.MetricData
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("panic: %v", r)
					}
				}()
				got, err = EvalExpr(context.Background(), exp, from, until, tt.m, noopGetTargetData)
			}()
			if tt.wantErr != nil {
				var parseErr parser.ParseError
				if !errors.Is(err, tt.wantErr) || !errors.As(err, &parseErr) {
					t.Fatalf("got error %v, want a ParseError wrapping %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("got error %v", err)
			}
			if len(got) != tt.series {
				t.Fatalf("got %d series, want %d", len(got), tt.series)
			}
		})
	}
}

func TestMovingMedianWindowBelowStepIsAbsent(t *testing.T) {
	exp, _, _ := parser.ParseExpr("movingMedian(a, '5min')")
	m := map[parser.MetricRequest][]*types.MetricData{{"a", -300, 1800}: {types.MakeMetricData("a", []float64{1, 2, 3}, 600, 0)}}
	got, err := EvalExpr(context.Background(), exp, 0, 1800, m, noopGetTargetData)
	if err != nil || len(got) != 1 {
		t.Fatalf("got %d series, error %v", len(got), err)
	}
	for i, v := range got[0].Values {
		if !math.IsNaN(v) || !got[0].IsAbsent[i] {
			t.Errorf("point %d = %v (absent %v), want an absent point", i, v, got[0].IsAbsent[i])
		}
	}
}
