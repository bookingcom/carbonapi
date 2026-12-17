package promapi

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

func TestMimirLimitRatioRange(t *testing.T) {
	points := []promwire.Sample{{Timestamp: 11000, Value: 7}, {Timestamp: 12400, Value: 9}}
	var data []engineFixtureSeries
	for i, row := range []string{"a", "b", "c", "d", "e", "f"} {
		var group string
		if i%2 == 0 {
			group = "x"
		} else {
			group = "y"
		}
		data = append(data, engineFixtureSeries{
			metric: "rank_ties",
			labels: []promwire.Label{{Name: "g", Value: group}, {Name: "row", Value: row}},
			points: points,
		})
	}
	api := engineRouteAPI(t, data, 0, "strict")
	store := queryable{tenant: "demo", backends: api.backends, limits: api.limits}
	engine := promql.NewEngine(promql.EngineOpts{
		Parser:        parser.NewParser(parser.Options{EnableExperimentalFunctions: true}),
		MaxSamples:    maxSamples,
		Timeout:       maxQueryTime,
		LookbackDelta: defaultLookback,
	})
	// Observed on Mimir 3.0.1 with the same labels in the head and blocks.
	for _, tc := range []struct {
		expr string
		want []string
	}{
		{expr: "limit_ratio(0.5, rank_ties)", want: []string{"c", "e", "d"}},
		{expr: "limit_ratio(-0.5, rank_ties)", want: []string{"a", "b", "f"}},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			start := time.UnixMilli(11000)
			q, err := engine.NewRangeQuery(t.Context(), store, nil, tc.expr, start, start.Add(1400*time.Millisecond), 700*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			matrix, err := q.Exec(t.Context()).Matrix()
			if err != nil {
				t.Fatal(err)
			}
			var rows []string
			for _, series := range matrix {
				rows = append(rows, series.Metric.Get("row"))
			}
			if !slices.Equal(rows, tc.want) {
				t.Fatalf("series order %v, want %v", rows, tc.want)
			}
		})
	}
}

func TestMimirLimitRatioLongLabels(t *testing.T) {
	sampler := promql.NewHashRatioSampler()
	// Mimir inclusion thresholds measured with 24 steps of bisection.
	for _, tc := range []struct {
		bytes int
		want  float64
	}{
		{254, 0.1780000627040863},
		{255, 0.4764331877231598},
		{256, 0.053080469369888306},
		{1024, 0.2957252562046051},
	} {
		value := strings.Repeat("é", tc.bytes/2) + strings.Repeat("z", tc.bytes%2)
		metric := labels.FromStrings("__name__", "rank_long_label", "row", strconv.Itoa(tc.bytes), "v", value)
		if got := sampler.SampleOffset(&metric); math.Abs(got-tc.want) > math.Ldexp(1, -25) {
			t.Errorf("%d-byte label: sampling offset %.16g, want approximately %.16g", tc.bytes, got, tc.want)
		}
	}
}
