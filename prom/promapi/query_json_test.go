package promapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

// spec: Small Prometheus JSON responses retain buffers up to 64 KiB for reuse.
func TestPerfQueryJSONPoolLimit(t *testing.T) {
	if maxPooledQueryJSONBytes != 64<<10 {
		t.Errorf("pooled query JSON capacity = %d bytes, want 64 KiB", maxPooledQueryJSONBytes)
	}
}

// spec: A 16-series instant Prometheus JSON response uses at most two heap allocations after warm-up.
func TestPerfQueryJSONAllocations(t *testing.T) {
	vector := make(promql.Vector, 16)
	for index := range vector {
		vector[index] = promql.Sample{T: 1234, F: float64(index), Metric: labels.FromStrings("instance", strconv.Itoa(index))}
	}
	var value parser.Value = vector
	recorder := httptest.NewRecorder()
	allocs := testing.AllocsPerRun(50, func() {
		recorder.Body.Reset()
		writeQueryJSON(recorder, value, nil, nil, true)
	})
	if allocs > 2 || recorder.Body.Len() == 0 {
		t.Errorf("JSON response used %v allocations for %d bytes, want at most 2 allocations and a nonempty response", allocs, recorder.Body.Len())
	}
}

func TestQueryJSONMatchesLegacy(t *testing.T) {
	rng := rand.New(rand.NewSource(27))
	negativeZero := math.Copysign(0, -1)
	floats := []float64{
		0, negativeZero, 1, -3.25, math.SmallestNonzeroFloat64, -math.MaxFloat64,
		math.NaN(), math.Float64frombits(0x7ff0000000000002), math.Inf(-1), math.Inf(1),
		1e-6, math.Nextafter(1e-6, 0), 1e21, math.Nextafter(1e21, 0), -1e-7, 1e9,
	}
	times := []int64{0, -1, 10, 100, -100, -1001, 1_798_000_000_010, math.MinInt64, math.MaxInt64}
	odd := "<>&\"\\/\b\f\r\n\t\x00\x1f\x7fé\u2028\u2029\xff"
	metrics := []labels.Labels{
		labels.EmptyLabels(),
		labels.FromStrings("__name__", "demo_metric", "region", "west", "namespace", "telemetry", "pod", "writer-0"),
		labels.New(labels.Label{Name: "odd_" + odd, Value: odd}, labels.Label{Name: "normal", Value: odd}),
		labels.New(labels.Label{Name: "same", Value: "first"}, labels.Label{Name: "same", Value: "last"}),
	}
	h := &histogram.FloatHistogram{
		Schema: 0, Count: 9, Sum: 8, ZeroThreshold: 0.001, ZeroCount: 2,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 3}}, PositiveBuckets: []float64{2, 0, 3},
		NegativeSpans: []histogram.Span{{Offset: 0, Length: 1}}, NegativeBuckets: []float64{2},
	}
	emptyHistogram := &histogram.FloatHistogram{Count: negativeZero, Sum: negativeZero, ZeroThreshold: negativeZero}
	values := []parser.Value{
		promql.Vector(nil), promql.Matrix(nil),
		promql.Vector{{Metric: metrics[2], H: h, T: -1001}, {H: emptyHistogram, T: 100}},
		promql.Matrix{{Metric: metrics[1]}, {Metric: metrics[2], Floats: []promql.FPoint{{T: 100, F: negativeZero}},
			Histograms: []promql.HPoint{{T: -1, H: h}, {T: 100, H: emptyHistogram}}}},
		promql.String{T: math.MinInt64, V: odd},
	}
	for i := 0; i < 512; i++ {
		f := math.Float64frombits(rng.Uint64())
		if i < len(floats) {
			f = floats[i]
		}
		at := int64(rng.Uint64())
		if i < len(times) {
			at = times[i]
		}
		metric := metrics[i%len(metrics)]
		values = append(values, promql.Scalar{T: at, V: f},
			promql.Vector{{Metric: metric, T: at, F: f}},
			promql.Matrix{{Metric: metric, Floats: []promql.FPoint{{T: at, F: f}}}})
	}
	// Exercise ASCII escape rules independently of the Unicode fallback, then
	// vary the order of control bytes and invalid UTF-8 around string boundaries.
	for i := 0; i < 128; i++ {
		var raw [24]byte
		_, _ = rng.Read(raw[:])
		ascii := raw
		for j := range ascii {
			ascii[j] &= 0x7f
		}
		for _, label := range []string{string(ascii[:]), string(raw[:])} {
			metric := labels.FromStrings("test", label)
			values = append(values, promql.String{T: 100, V: label},
				promql.Vector{{Metric: metric, T: 100, F: 1}})
		}
	}
	for i, value := range values {
		var warnings, infos []string
		if i%2 == 0 {
			warnings = []string{"z last", odd, "a first"}
		}
		if i%3 == 0 {
			infos = []string{"info " + odd, ""}
		}
		for _, frontend := range []bool{false, true} {
			want := httptest.NewRecorder()
			writeLegacyQueryJSON(want, value, warnings, infos, frontend)
			got := httptest.NewRecorder()
			writeQueryJSON(got, value, warnings, infos, frontend)
			compareQueryJSON(t, got, want, i, value.Type(), frontend, "")
		}
	}
}

func TestQueryJSONLargeAndCompressedMatchesLegacy(t *testing.T) {
	matrix := make(promql.Matrix, 64)
	for row := range matrix {
		series := &matrix[row]
		series.Metric = labels.FromStrings("__name__", "container_cpu_usage_seconds_total", "pod", fmt.Sprint(row))
		series.Floats = make([]promql.FPoint, 192)
		for point := range series.Floats {
			series.Floats[point] = promql.FPoint{T: 1_798_000_000_042 + int64(point)*60_000, F: float64(row*point) / 17}
		}
	}
	for i, value := range []parser.Value{promql.Matrix(matrix), promql.String{V: strings.Repeat("<&", 150)}, promql.Vector{}} {
		for _, frontend := range []bool{false, true} {
			for _, offer := range []string{"", "gzip", "gzip, identity;q=0", "deflate, identity;q=0"} {
				render := func(legacy bool) *httptest.ResponseRecorder {
					w := httptest.NewRecorder()
					r := httptest.NewRequest(http.MethodGet, "/api/v1/query_range", nil)
					r.Header.Set(TenantHeader, "demo")
					r.Header.Set("Accept-Encoding", offer)
					write := writeQueryJSON
					if legacy {
						write = writeLegacyQueryJSON
					}
					handler := func(w http.ResponseWriter, _ *http.Request) {
						write(w, value, []string{"warning"}, []string{"info"}, frontend)
					}
					if frontend {
						writeFrontendResponse(w, r, handler)
					} else {
						querierHTTP(handler, querierPolicy{flush: true})(w, r)
					}
					return w
				}
				compareQueryJSON(t, render(false), render(true), i, value.Type(), frontend, offer)
			}
		}
	}
}

func compareQueryJSON(t *testing.T, got, want *httptest.ResponseRecorder, i int, kind parser.ValueType, frontend bool, offer string) {
	t.Helper()
	if got.Code != want.Code || !reflect.DeepEqual(got.Header(), want.Header()) {
		t.Fatalf("case %d %s frontend=%t accept-encoding=%q: got %d %v; want %d %v",
			i, kind, frontend, offer, got.Code, got.Header(), want.Code, want.Header())
	}
	if !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
		t.Fatalf("case %d %s frontend=%t accept-encoding=%q: got (%d bytes) %.640q; want (%d bytes) %.640q",
			i, kind, frontend, offer, got.Body.Len(), got.Body.Bytes(), want.Body.Len(), want.Body.Bytes())
	}
}

// Keep the previous two-stage encoder as an independent byte oracle.
func writeLegacyQueryJSON(w http.ResponseWriter, value parser.Value, warnings, infos []string, frontend bool) {
	d := queryData{ResultType: value.Type(), Result: value}
	switch v := value.(type) {
	case promql.Vector:
		d.Result = legacyVectorJSON(v, frontend)
	case promql.Matrix:
		d.Result = legacyMatrixJSON(v, frontend)
	case promql.Scalar:
		if frontend && v.V == 0 {
			v.V = 0
		}
		d.Result = v
	}
	writeJSON(w, response{Status: "success", Data: d, Warnings: warnings, Infos: infos}, false)
}

var legacyQueryLabels = jsoniter.Config{EscapeHTML: false}.Froze()

func legacyVectorJSON(v promql.Vector, frontend bool) json.RawMessage {
	b := []byte{'['}
	var stream *jsoniter.Stream
	if !frontend {
		stream = jsoniter.NewStream(legacyQueryLabels, nil, 0)
	}
	for i, s := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendLegacyMetric(b, s.Metric, stream)
		if s.H == nil {
			b = append(b, `,"value":`...)
			b = appendLegacyPoint(b, s.T, s.F, frontend, frontend)
		} else {
			b = append(b, `,"histogram":`...)
			b = appendHistogramPoint(b, s.T, s.H, frontend)
		}
		b = append(b, '}')
	}
	return append(b, ']')
}

func legacyMatrixJSON(m promql.Matrix, frontend bool) json.RawMessage {
	b := []byte{'['}
	stream := jsoniter.NewStream(legacyQueryLabels, nil, 0)
	for i, s := range m {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendLegacyMetric(b, s.Metric, stream)
		if len(s.Floats) > 0 {
			b = append(b, `,"values":[`...)
			for j, p := range s.Floats {
				if j > 0 {
					b = append(b, ',')
				}
				b = appendLegacyPoint(b, p.T, p.F, false, frontend)
			}
			b = append(b, ']')
		}
		if len(s.Histograms) > 0 {
			b = append(b, `,"histograms":[`...)
			for j, p := range s.Histograms {
				if j > 0 {
					b = append(b, ',')
				}
				b = appendHistogramPoint(b, p.T, p.H, frontend)
			}
			b = append(b, ']')
		}
		b = append(b, '}')
	}
	return append(b, ']')
}

func appendLegacyMetric(b []byte, ls labels.Labels, stream *jsoniter.Stream) []byte {
	b = append(b, `{"metric":`...)
	if stream == nil {
		// Frontend instant vectors use the labels' JSON marshaler.
		metric, _ := ls.MarshalJSON()
		return append(b, metric...)
	}
	stream.SetBuffer(b)
	writeLabelSet(stream, ls)
	return stream.Buffer()
}

func appendLegacyPoint(b []byte, at int64, value float64, shortest, frontend bool) []byte {
	var timestamp string
	if shortest {
		timestamp = strconv.FormatFloat(float64(at)/1000, 'f', -1, 64)
	} else {
		seconds, milliseconds := uint64(at)/1000, uint64(at)%1000
		if at < 0 {
			seconds, milliseconds = -uint64(at)/1000, -uint64(at)%1000
			timestamp = "-"
		}
		timestamp += strconv.FormatUint(seconds, 10)
		if milliseconds != 0 {
			timestamp += fmt.Sprintf(".%03d", milliseconds)
		}
	}
	if frontend && value == 0 {
		value = 0
	}
	format := byte('f')
	if !shortest {
		if abs := math.Abs(value); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
			format = 'e'
		}
	}
	b = append(b, '[')
	b = append(b, timestamp...)
	b = append(b, ',', '"')
	b = append(b, strconv.FormatFloat(value, format, -1, 64)...)
	return append(b, '"', ']')
}

func TestInstantSampleJSONFloatNotation(t *testing.T) {
	samples := []struct {
		name           string
		value          float64
		fixed, compact string
	}{
		{"small", 3.750000000000016e-8, "0.00000003750000000000016", "3.750000000000016e-08"},
		{"negative_small", -2.125e-7, "-0.0000002125", "-2.125e-07"},
		{"small_boundary", 1e-6, "0.000001", "0.000001"},
		{"large_boundary", 1e21, "1000000000000000000000", "1e+21"},
		{"negative_large", -1.25e23, "-125000000000000000000000", "-1.25e+23"},
		{"negative_zero", math.Copysign(0, -1), "0", "-0"},
	}
	data := make([]engineFixtureSeries, 0, len(samples))
	for _, sample := range samples {
		data = append(data, engineFixtureSeries{
			metric: "demo_" + sample.name,
			points: []promwire.Sample{{Timestamp: 11000, Value: sample.value}},
		})
	}
	mux := http.NewServeMux()
	engineRouteAPI(t, data, 24*time.Hour, "strict").RegisterQueries(mux, "")
	for _, sample := range samples {
		t.Run(sample.name, func(t *testing.T) {
			metric := "demo_" + sample.name
			prefix := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"` + metric + `"},"value":[`
			const suffix = `"]}]}}`
			checkInstantQueryJSON(t, mux, "/prometheus", metric, "11.230", prefix+`11.23,"`+sample.fixed+suffix)
			checkInstantQueryJSON(t, mux, "", metric, "11.230", prefix+`11.230,"`+sample.compact+suffix)
		})
	}
}

func checkInstantQueryJSON(t *testing.T, handler http.Handler, prefix, query, at, want string) {
	t.Helper()
	form := url.Values{"query": {query}, "time": {at}}
	request := httptest.NewRequest(http.MethodPost, prefix+"/api/v1/query", strings.NewReader(form.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set(TenantHeader, "demo")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Body.String() != want {
		t.Fatalf("%s query %q: got HTTP %d %s, want HTTP 200 %s", prefix, query, response.Code, response.Body, want)
	}
}
