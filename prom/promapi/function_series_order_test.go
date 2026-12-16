package promapi

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"
)

func TestStrictFunctionSeriesOrder(t *testing.T) {
	one := []promwire.Sample{{Timestamp: 11000, Value: 1}}
	hist := prompb.FromFloatHistogram(11000, &histogram.FloatHistogram{
		Schema: 0, Count: 1, Sum: 1,
		PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []float64{1},
	})
	histogramPoint := []promwire.Sample{{Timestamp: 11000, Histogram: &hist}}
	data := []engineFixtureSeries{
		{"row_a_hist", []promwire.Label{{Name: "zone", Value: "z"}}, histogramPoint},
		{"row_c_hist", []promwire.Label{{Name: "zone", Value: "a"}}, histogramPoint},
		{"row_mix_bucket", []promwire.Label{{Name: "a", Value: "after"}, {Name: "job", Value: "q"}, {Name: "le", Value: "8"}}, histogramPoint},
		{"row_mix_bucket", []promwire.Label{{Name: "job", Value: "w"}}, histogramPoint},
		{"row_right_total", []promwire.Label{{Name: "a", Value: "a"}, {Name: "job", Value: "z"}}, one},
		{"present", []promwire.Label{{Name: "zone", Value: "x"}}, one},
		{"other", []promwire.Label{{Name: "zone", Value: "z"}}, one},
	}
	for _, spec := range []struct {
		metric, bound, zone string
		count               float64
	}{
		{"broken_bucket", "1", "", 10}, {"broken_bucket", "2", "", 5}, {"broken_bucket", "+Inf", "", 15},
		{"ordered_bucket", "1", "x", 2}, {"ordered_bucket", "9", "x", 3}, {"ordered_bucket", "+Inf", "x", 4},
		{"ordered_bucket", "2", "y", 2}, {"ordered_bucket", "3", "y", 3}, {"ordered_bucket", "+Inf", "y", 4},
		{"row_b_hist", "1", "c", 2}, {"row_b_hist", "+Inf", "c", 4},
	} {
		ls := []promwire.Label{{Name: "le", Value: spec.bound}}
		if spec.zone != "" {
			ls = append(ls, promwire.Label{Name: "zone", Value: spec.zone})
		}
		data = append(data, engineFixtureSeries{spec.metric, ls, []promwire.Sample{{Timestamp: 11000, Value: spec.count}}})
	}
	mux := http.NewServeMux()
	engineRouteAPI(t, data, 24*time.Hour, "strict").RegisterQueries(mux, "")

	// These instant orders were captured from Mimir 3.0.1. The range
	// frontend orders the same rows by label set.
	ordered := `histogram_quantile(0.5, ordered_bucket)`
	right := `label_replace(vector(1), "side", "right", "", "")`
	zone := func(value string) map[string]string { return map[string]string{"zone": value} }
	rightLabels := map[string]string{"side": "right"}
	present := map[string]string{"__name__": "present", "zone": "x"}
	other := map[string]string{"__name__": "other", "zone": "z"}
	for _, tc := range []struct {
		name, query   string
		instantLabels []map[string]string
		rangeLabels   []map[string]string
	}{
		{"quantile_with_label_replace",
			`histogram_quantile(0.5, broken_bucket) or label_replace(histogram_quantile(0.95, broken_bucket), "side", "right", "", "")`,
			[]map[string]string{rightLabels, {}}, []map[string]string{{}, rightLabels}},
		{"quantile_grouped_or", `sum by (zone) (` + ordered + `) or ` + right,
			[]map[string]string{rightLabels, zone("y"), zone("x")}, []map[string]string{rightLabels, zone("x"), zone("y")}},
		{"quantile_and", ordered + ` and on(zone) ` + ordered,
			[]map[string]string{zone("y"), zone("x")}, []map[string]string{zone("x"), zone("y")}},
		{"malformed_last_bucket", `histogram_quantile(0.5, label_replace(ordered_bucket, "le", "invalid", "le", "9")) or ` + right,
			[]map[string]string{rightLabels, zone("y"), zone("x")}, []map[string]string{rightLabels, zone("x"), zone("y")}},
		{"histogram_fraction", `histogram_fraction(0, 10, (row_c_hist or row_b_hist) or row_a_hist) or ` + right,
			[]map[string]string{rightLabels, zone("z"), zone("c"), zone("a")}, []map[string]string{rightLabels, zone("a"), zone("c"), zone("z")}},
		{"quantile_unless", ordered + ` unless on(zone) label_replace(vector(1), "zone", "z", "", "")`,
			[]map[string]string{zone("y"), zone("x")}, []map[string]string{zone("x"), zone("y")}},
		{"native_and_classic", `histogram_quantile(0.5, (row_c_hist or row_b_hist) or row_a_hist) or ` + right,
			[]map[string]string{rightLabels, zone("z"), zone("c"), zone("a")}, []map[string]string{rightLabels, zone("a"), zone("c"), zone("z")}},
		{"native_histogram_with_bucket_label",
			`histogram_quantile(0.5, row_mix_bucket) or (row_right_total or label_replace(label_replace(vector(1), "a", "after", "", ""), "job", "q", "", ""))`,
			[]map[string]string{
				{"a": "after", "job": "q"},
				{"__name__": "row_right_total", "a": "a", "job": "z"},
				{"a": "after", "job": "q", "le": "8"},
				{"job": "w"},
			}, []map[string]string{
				{"__name__": "row_right_total", "a": "a", "job": "z"},
				{"a": "after", "job": "q"},
				{"a": "after", "job": "q", "le": "8"},
				{"job": "w"},
			}},
		{"absent", `absent(missing{zone="x"}) or absent(missing{zone="y"})`,
			[]map[string]string{zone("y"), zone("x")}, []map[string]string{zone("x"), zone("y")}},
		{"absent_with_no_points", `(present or absent(present)) or other`,
			[]map[string]string{other, present}, []map[string]string{other, present}},
		{"absent_over_time", `absent_over_time(missing{zone="x"}[1m]) or absent_over_time(missing{zone="y"}[1m])`,
			[]map[string]string{zone("y"), zone("x")}, []map[string]string{zone("x"), zone("y")}},
		{"absent_over_time_with_no_points", `(present or absent_over_time(present[1m])) or other`,
			[]map[string]string{other, present}, []map[string]string{other, present}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, route := range []struct {
				endpoint string
				want     []map[string]string
			}{
				{"query", tc.instantLabels},
				{"query_range", tc.rangeLabels},
			} {
				response := strictFixtureRequest("/prometheus", route.endpoint, tc.query).serve(mux)
				if response.Code != http.StatusOK {
					t.Fatalf("%s HTTP %d: %s", route.endpoint, response.Code, response.Body)
				}
				var body struct {
					Data struct {
						Result []struct{ Metric map[string]string }
					}
				}
				if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				got := make([]map[string]string, 0, len(body.Data.Result))
				for _, series := range body.Data.Result {
					got = append(got, series.Metric)
				}
				if !reflect.DeepEqual(got, route.want) {
					t.Fatalf("%s labels %v, want %v", route.endpoint, got, route.want)
				}
			}
		})
	}
}
