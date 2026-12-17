package promapi

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestStrictHistogramAnnotationParity(t *testing.T) {
	const start = 1704067200000
	const step = 15000
	const points = 25
	var data []engineFixtureSeries
	appendSeries := func(name string, labels []promwire.Label, point func(int) promwire.Sample) {
		samples := make([]promwire.Sample, points)
		for i := range samples {
			samples[i] = point(i)
			samples[i].Timestamp = start + int64(i)*step
		}
		data = append(data, engineFixtureSeries{name, labels, samples})
	}
	exp := func(n int) *histogram.FloatHistogram {
		return &histogram.FloatHistogram{
			Schema: 0, Count: float64(n), Sum: float64(n),
			PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []float64{float64(n)},
		}
	}
	custom := func(n int, bounds ...float64) *histogram.FloatHistogram {
		h := exp(n)
		h.Schema, h.CustomValues = histogram.CustomBucketsSchema, bounds
		return h
	}
	native := func(i int, h *histogram.FloatHistogram) promwire.Sample {
		p := prompb.FromFloatHistogram(start+int64(i)*step, h)
		return promwire.Sample{Histogram: &p}
	}
	addNative := func(name string, labels []promwire.Label, makeHist func(int) *histogram.FloatHistogram) {
		appendSeries(name, labels, func(i int) promwire.Sample { return native(i, makeHist(i+1)) })
	}
	addFloat := func(name string, labels []promwire.Label, coefficient float64) {
		appendSeries(name, labels, func(i int) promwire.Sample { return promwire.Sample{Value: coefficient * float64(i+1)} })
	}
	for _, spec := range []struct {
		bound, zone string
		coefficient float64
	}{
		{"1", "x", 2}, {"9", "x", 3}, {"+Inf", "x", 4},
		{"2", "y", 2}, {"3", "y", 3}, {"+Inf", "y", 4},
	} {
		addFloat("row_order_bucket", []promwire.Label{{Name: "le", Value: spec.bound}, {Name: "zone", Value: spec.zone}}, spec.coefficient)
	}
	for _, spec := range []struct {
		bound       string
		coefficient float64
	}{{"1", 10}, {"2", 5}, {"+Inf", 15}} {
		addFloat("broken_bucket", []promwire.Label{{Name: "le", Value: spec.bound}}, spec.coefficient)
		addFloat("classic_and_native", []promwire.Label{{Name: "le", Value: spec.bound}}, spec.coefficient)
		addFloat("row_b_mix_bucket", []promwire.Label{{Name: "job", Value: "c"}, {Name: "le", Value: spec.bound}}, 3)
	}
	addFloat("missing_bucket", nil, 1)
	addFloat("bad_bucket", []promwire.Label{{Name: "le", Value: "not-a-number"}}, 1)
	addFloat("binary_float", nil, 2)
	addFloat("typed_gauge", []promwire.Label{{Name: "__type__", Value: "gauge"}}, 3)
	addFloat("aggregate_mix", []promwire.Label{{Name: "kind", Value: "float"}}, 2)
	addNative("aggregate_mix", []promwire.Label{{Name: "kind", Value: "hist"}}, exp)
	addNative("native_counter", nil, exp)
	addNative("classic_and_native", nil, exp)
	addNative("row_a_mix_bucket", []promwire.Label{{Name: "job", Value: "z"}}, exp)
	addNative("row_c_mix_bucket", []promwire.Label{{Name: "job", Value: "a"}}, exp)
	addNative("native_nan", nil, func(n int) *histogram.FloatHistogram {
		h := exp(n)
		h.Count *= 2
		h.Sum = math.NaN()
		h.CounterResetHint = histogram.GaugeType
		return h
	})
	addNative("native_gauge", nil, func(n int) *histogram.FloatHistogram {
		h := exp(n)
		h.CounterResetHint = histogram.GaugeType
		return h
	})
	addNative("native_reset", nil, func(n int) *histogram.FloatHistogram {
		h := exp(n)
		if n >= 14 {
			h = exp(n - 13)
		}
		if n == 14 {
			h.CounterResetHint = histogram.CounterReset
		} else if n > 1 {
			h.CounterResetHint = histogram.NotCounterReset
		}
		return h
	})
	appendSeries("time_mix", nil, func(i int) promwire.Sample {
		if i%2 == 0 {
			return promwire.Sample{Value: float64(i + 1)}
		}
		return native(i, exp(i+1))
	})
	addNative("schema_mix", []promwire.Label{{Name: "kind", Value: "exp"}}, exp)
	addNative("schema_mix", []promwire.Label{{Name: "kind", Value: "custom"}}, func(n int) *histogram.FloatHistogram { return custom(n, 1, 2, 4) })
	addNative("native_custom_a", nil, func(n int) *histogram.FloatHistogram { return custom(n, 1, 2, 4) })
	addNative("native_custom_b", nil, func(n int) *histogram.FloatHistogram { return custom(n, 1, 3, 4) })
	addNative("schema_time_mix", nil, func(n int) *histogram.FloatHistogram {
		if n < 14 {
			return exp(n)
		}
		return custom(n, 1, 2, 4)
	})
	addNative("custom_time_mix", nil, func(n int) *histogram.FloatHistogram {
		if n < 14 {
			return custom(n, 1, 2, 4)
		}
		return custom(n, 1, 3, 4)
	})

	// The production Select response is in labels order. The shared
	// fixture encoder reverses its input to catch accidental order dependence.
	slices.SortFunc(data, func(a, b engineFixtureSeries) int {
		return labels.Compare(histogramFixtureLabels(b), histogramFixtureLabels(a))
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		window, err := decodeFixtureWindow(request)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		matchers, err := histogramFixtureMatchers(request)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", promwire.ContentType)
		_, _ = w.Write(encodeFilteredEngineFixture(data, window, func(series engineFixtureSeries) bool {
			ls := histogramFixtureLabels(series)
			for _, matcher := range matchers {
				if !matcher.Matches(ls.Get(matcher.Name)) {
					return false
				}
			}
			return true
		}))
	}))
	t.Cleanup(server.Close)
	api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 24*time.Hour, DiscoveryOptions{}, QueryLimits{}, FrontendOptions{Engine: "strict"})
	if err != nil {
		t.Fatal(err)
	}
	api.backends = []backend{{url: server.URL, client: server.Client()}}
	mux := http.NewServeMux()
	api.RegisterQueries(mux, "")
	// Each golden records the exact native Mimir 3.0.1 frontend body, with
	// the same selectors, sample timestamps, labels and histogram buckets.
	var rows []struct {
		Name, Endpoint string
		Params         map[string]string
		Status         int
		Body           json.RawMessage
	}
	contents, err := os.ReadFile("testdata/histogram-annotation-parity.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(contents, &rows); err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		t.Run(row.Name+"/"+row.Endpoint, func(t *testing.T) {
			params := make(url.Values, len(row.Params))
			for k, v := range row.Params {
				params.Set(k, v)
			}
			rec := engineRouteRequest{"/prometheus", row.Endpoint, params}.serve(mux)
			if rec.Code != row.Status || rec.Body.String() != string(row.Body) {
				t.Fatalf("got HTTP %d %s\nwant HTTP %d %s", rec.Code, rec.Body, row.Status, row.Body)
			}
		})
	}
}

func histogramFixtureLabels(series engineFixtureSeries) labels.Labels {
	ls := labels.NewScratchBuilder(len(series.labels) + 1)
	ls.Add(labels.MetricName, series.metric)
	for _, l := range series.labels {
		ls.Add(l.Name, l.Value)
	}
	ls.Sort()
	return ls.Labels()
}

func histogramFixtureMatchers(request []byte) ([]*labels.Matcher, error) {
	var matchers []*labels.Matcher
	for len(request) > 0 {
		field, wire, n := protowire.ConsumeTag(request)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		request = request[n:]
		if field != 3 || wire != protowire.BytesType {
			n = protowire.ConsumeFieldValue(field, wire, request)
			if n < 0 {
				return nil, protowire.ParseError(n)
			}
			request = request[n:]
			continue
		}
		matcher, n := protowire.ConsumeBytes(request)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		request = request[n:]
		var parts [4]string
		for len(matcher) > 0 {
			field, wire, n := protowire.ConsumeTag(matcher)
			if n < 0 || field < 1 || field >= 4 || wire != protowire.BytesType {
				return nil, fmt.Errorf("invalid matcher field %d", field)
			}
			part, length := protowire.ConsumeString(matcher[n:])
			if length < 0 {
				return nil, protowire.ParseError(length)
			}
			parts[field] = part
			matcher = matcher[n+length:]
		}
		var kind labels.MatchType
		switch parts[3] {
		case "=":
			kind = labels.MatchEqual
		case "!=":
			kind = labels.MatchNotEqual
		case "=~":
			kind = labels.MatchRegexp
		case "!~":
			kind = labels.MatchNotRegexp
		default:
			return nil, fmt.Errorf("invalid matcher operation %q", parts[3])
		}
		m, err := labels.NewMatcher(kind, parts[1], parts[2])
		if err != nil {
			return nil, err
		}
		matchers = append(matchers, m)
	}
	return matchers, nil
}
