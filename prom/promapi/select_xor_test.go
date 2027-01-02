package promapi

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

// spec: The 64-point strict HTTPS range fixture fits its decoded byte limit with XOR rather than scalar samples.
func TestPerfStrictSelectNegotiatesXORWithinResponseLimit(t *testing.T) {
	const metric = "demo_float"
	points := make([]promwire.Sample, 64)
	for i := range points {
		points[i] = promwire.Sample{Timestamp: int64(i+1) * 1000, Value: 7}
	}
	points[16].Value = math.Copysign(0, -1)
	points[32].Value = math.Float64frombits(value.StaleNaN)
	data := []engineFixtureSeries{{metric: metric, points: points}}
	scalar := encodeFilteredEngineFixture(data, rangeSplit{0, 64000}, func(engineFixtureSeries) bool { return true })
	label := fixtureBytes(fixtureBytes(nil, 1, []byte("__name__")), 2, []byte(metric))
	frame := fixtureBytes(nil, 1, label)
	xor := fixtureBytes([]byte{0x08, 5}, 2, fixtureBytes(frame, 6, testXORChunks(t, points, 16)))
	xor = append(xor, 0x20, 1)
	limit := int64(len(xor))
	if limit >= int64(len(scalar)) {
		t.Fatal("test requires a byte limit between the two decoded body lengths")
	}
	query := engineRouteRequest{endpoint: "query_range", params: url.Values{
		"query": {metric}, "start": {"1"}, "end": {"64"}, "step": {"1"},
	}}
	run := func(limit int64, accept bool) *httptest.ResponseRecorder {
		t.Helper()
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/prom/v1/select" || r.Header.Get("X-Prom-Select-Chunks") != "xor" {
				t.Errorf("unexpected Select offer: %s %q", r.URL.Path, r.Header.Get("X-Prom-Select-Chunks"))
			}
			body := scalar
			if accept {
				body = xor
			}
			w.Header().Set("Content-Type", promwire.ContentType)
			w.Header().Set("Content-Encoding", "gzip")
			writer := gzip.NewWriter(w)
			_, _ = writer.Write(body)
			if err := writer.Close(); err != nil {
				t.Error(err)
			}
		}))
		defer srv.Close()
		api := newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{MaxResponseBytes: limit}, 0, FrontendOptions{Engine: "strict"})
		mux := http.NewServeMux()
		api.RegisterQueries(mux, "")
		return query.serve(mux)
	}
	baseline := run(int64(len(scalar))+1, false)
	if baseline.Code != http.StatusOK || !strings.Contains(baseline.Body.String(), `[64,"7"]`) {
		t.Fatalf("scalar baseline: HTTP %d %s", baseline.Code, baseline.Body)
	}
	if got := run(limit, true); got.Code != baseline.Code || got.Body.String() != baseline.Body.String() {
		t.Fatalf("XOR returned HTTP %d %s, want HTTP %d %s", got.Code, got.Body, baseline.Code, baseline.Body)
	}
	const oversize = `{"status":"error","errorType":"internal","error":"expanding series: HTTPS backend response exceeds the byte limit"}`
	if got := run(limit, false); got.Code != http.StatusInternalServerError || got.Body.String() != oversize {
		t.Fatalf("declined XOR returned HTTP %d %s, want HTTP 500 %s", got.Code, got.Body, oversize)
	}
}

// spec: A declined strict range offer retries once with XOR still enabled.
func TestPerfStrictSelectOfferRetriesWithXOR(t *testing.T) {
	const metric = "demo_counters"
	points := make([]promwire.Sample, 64)
	for i := range points {
		points[i] = promwire.Sample{Timestamp: int64(i+1) * 1000, Value: float64(i)}
	}
	raw := []engineFixtureSeries{{metric: metric, points: points}}
	scalar := encodeFilteredEngineFixture(raw, rangeSplit{0, 64000}, func(engineFixtureSeries) bool { return true })
	label := fixtureBytes(fixtureBytes(nil, 1, []byte("__name__")), 2, []byte(metric))
	frame := fixtureBytes(fixtureBytes(nil, 1, label), 6, testXORChunks(t, points, 64))
	xor := append(fixtureBytes([]byte{8, 5}, 2, frame), 32, 1)
	if len(xor) >= len(scalar) {
		t.Fatal("fixture requires XOR to fit a smaller byte limit than scalar")
	}

	for _, tc := range []struct {
		name, demand          string
		guard, instant, mixed bool
		prepared              bool
	}{
		{name: "declined range", demand: selectRangeMode},
		{name: "scalar range hits guard", demand: selectRangeMode, guard: true},
		{name: "declined instant range", demand: selectRangeMode, instant: true},
		{name: "old peer ignores XOR", demand: selectRangeMode, mixed: true},
		{name: "old peer ignores source XOR", demand: selectRangeMode, instant: true, mixed: true},
		{name: "scalar aggregate hits guard", demand: "2", guard: true},
		{name: "prepared range refuses before decode", demand: selectRangeMode, guard: true, prepared: true},
		{name: "prepared aggregate refuses before decode", demand: "2", guard: true, prepared: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr := "sum(last_over_time(" + metric + "[64s]))"
			if tc.demand == "2" {
				expr = "sum(" + metric + ")"
			}
			query := engineRouteRequest{endpoint: "query_range", params: url.Values{
				"query": {expr}, "start": {"1"}, "end": {"64"}, "step": {"1"},
			}}
			if tc.instant {
				query = engineRouteRequest{endpoint: "query", params: url.Values{"query": {expr}, "time": {"64"}}}
			}
			run := func(retry bool) *httptest.ResponseRecorder {
				t.Helper()
				var calls atomic.Int32
				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					call := calls.Add(1)
					mode := r.Header.Get(selectAggregateHeader)
					chunks := r.Header.Get("X-Prom-Select-Chunks")
					meta := r.Header.Get("X-Prom-Select-Metadata")
					w.Header().Set("Content-Type", promwire.ContentType)
					if retry && call == 1 {
						if mode != tc.demand || chunks != "" {
							t.Errorf("initial Select: mode %q, chunks %q, want %q and no chunks", mode, chunks, tc.demand)
						}
						// A legacy decline can reach the streaming limit. A
						// prepared decline must be rejected before any read.
						if tc.prepared {
							w.Header().Set(selectDecodedBytesHeader, strconv.Itoa(len(scalar)))
							w.Header().Set(testUnreadSelectHeader, "1")
						}
						w.Header().Set("Content-Encoding", "gzip")
						writer := gzip.NewWriter(w)
						_, _ = writer.Write(scalar)
						if err := writer.Close(); err != nil {
							t.Error(err)
						}
						return
					}
					body := scalar
					if retry {
						wantChunks, wantMeta := "xor", ""
						if tc.instant {
							wantChunks, wantMeta = selectXORSourceSeriesMode, "chunks"
						}
						if mode != "" || chunks != wantChunks || meta != wantMeta {
							t.Errorf("ordinary retry headers: aggregate %q, chunks %q, metadata %q, want %q and %q",
								mode, chunks, meta, wantChunks, wantMeta)
						}
						if !tc.mixed {
							body = xor
							if tc.instant {
								w.Header().Set("X-Prom-Select-Chunks", selectXORSourceSeriesMode)
								w.Header().Set(selectCapabilitiesHeader, "source-series")
							}
						}
					}
					_, _ = w.Write(body)
				}))
				defer srv.Close()
				limit := int64(len(scalar))
				if tc.guard && retry {
					limit = int64(len(xor))
				}
				api := newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{MaxResponseBytes: limit}, 0, FrontendOptions{Engine: "strict"})
				if tc.prepared {
					rejectSelectBodyReads(t, api)
				}
				if retry && tc.demand == selectRangeMode {
					caps := selectRangeGroups
					if !tc.guard {
						caps |= selectSourceSeries
					}
					api.backends[0].capabilities.Store(uint32(caps))
				}
				mux := http.NewServeMux()
				api.RegisterQueries(mux, "")
				result := query.serve(mux)
				wantCalls := int32(1)
				if retry {
					wantCalls++
				}
				if got := calls.Load(); got != wantCalls {
					t.Errorf("got %d Select calls, want %d", got, wantCalls)
				}
				return result
			}
			want := run(false)
			if want.Code != http.StatusOK || !strings.Contains(want.Body.String(), "63") {
				t.Fatalf("scalar reply: HTTP %d %s", want.Code, want.Body)
			}
			got := run(true)
			if got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
				t.Fatalf("retry reply: HTTP %d %s, want HTTP %d %s", got.Code, got.Body, want.Code, want.Body)
			}
		})
	}
}

func TestRemoteReadNegotiatedSelectChunks(t *testing.T) {
	fixture := readFixture(true)
	points := make([]promwire.Sample, len(fixture[0].Samples))
	for i, sample := range fixture[0].Samples {
		points[i] = promwire.Sample{Timestamp: sample.Timestamp, Value: sample.Value}
	}
	chunks := testXORChunks(t, points, 2)
	label := protowire.AppendString([]byte{0x0a}, "__name__")
	label = protowire.AppendString(append(label, 0x12), "demo_float")
	frame := protowire.AppendBytes([]byte{0x0a}, label)
	frame = protowire.AppendBytes(append(frame, 0x32), chunks)
	body := protowire.AppendBytes([]byte{0x08, 5, 0x12}, frame)
	query := fixtureQuery(1000, 4000, "demo_float")
	request := encodeReadFixture(t, &prompb.ReadRequest{Queries: []*prompb.Query{query},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS}})
	for _, tc := range []struct {
		name   string
		finish []byte
		limit  int
		status int
	}{
		{"complete", []byte{0x20, 1}, 4, 200},
		{"sample budget", []byte{0x20, 1}, 3, 422},
		{"truncated", nil, 4, 500},
		{"trailing data", []byte{0x20, 1, 0x20, 1}, 4, 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := routedReadTestAPI(t, QueryLimits{MaxSamples: tc.limit}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/prom/v1/select" || r.Header.Get("X-Prom-Select-Chunks") != "source" {
					t.Errorf("unexpected select negotiation: %s %v", r.URL.Path, r.Header)
				}
				w.Header().Set("Content-Type", promwire.ContentType)
				_, _ = w.Write(body)
				_, _ = w.Write(tc.finish)
			}))
			w := invokeRead(mux, "/api/v1/read", request, "")
			if w.Code != tc.status {
				t.Fatalf("got %d %q, want %d", w.Code, w.Body, tc.status)
			}
			if w.Code == http.StatusOK {
				want := &prompb.ReadResponse{Results: []*prompb.QueryResult{{Timeseries: []*prompb.TimeSeries{&fixture[0]}}}}
				equalRemoteRead(t, decodeRemoteResponse(t, w.Header(), w.Body.Bytes(), 1), want)
			} else if w.Code == 422 && !strings.Contains(w.Body.String(), "too many samples") {
				t.Fatal(w.Body.String())
			}
		})
	}
	it := &xorIterator{}
	it.reset(chunks)
	if typ := it.Seek(2000); typ != chunkenc.ValFloat {
		t.Fatal(typ, it.Err())
	}
	if ts, v := it.At(); ts != 2000 || math.Float64bits(v) != 1<<63 {
		t.Fatalf("seek got timestamp %d, value bits %016x", ts, math.Float64bits(v))
	}
}

func testXORChunks(t *testing.T, points []promwire.Sample, size int) []byte {
	t.Helper()
	var chunks []byte
	for offset := 0; offset < len(points); offset += size {
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range points[offset:min(offset+size, len(points))] {
			app.Append(0, s.Timestamp, s.Value)
		}
		chunks = binary.AppendUvarint(chunks, uint64(len(chunk.Bytes())))
		chunks = append(chunks, chunk.Bytes()...)
	}
	return chunks
}

// spec: Strict instant HTTPS Select preserves both source label groups in the 64-point XOR fixture.
func TestPerfStrictInstantSelectNegotiatesXORWithSourceSeries(t *testing.T) {
	const metric = "demo_float_total"
	points := make([]promwire.Sample, 64)
	for i := range points {
		points[i] = promwire.Sample{Timestamp: int64(57+i) * 1000, Value: float64(i)}
	}
	fixture := []engineFixtureSeries{
		{metric: metric, labels: []promwire.Label{{Name: "ordinal", Value: "0"}, {Name: "persona", Value: "west"}}, points: points},
		{metric: metric, labels: []promwire.Label{{Name: "ordinal", Value: "1"}, {Name: "persona", Value: "east"}}, points: points},
		{metric: metric, labels: []promwire.Label{{Name: "ordinal", Value: "2"}, {Name: "persona", Value: "west"}}},
	}
	scalar := encodeFilteredEngineFixture([]engineFixtureSeries{fixture[1], fixture[0]}, rangeSplit{0, 120000}, func(engineFixtureSeries) bool { return true })
	xor := []byte{0x08, 5}
	for _, row := range fixture {
		var frame []byte
		for _, label := range append([]promwire.Label{{Name: "__name__", Value: row.metric}}, row.labels...) {
			field := fixtureBytes(nil, 1, []byte(label.Name))
			field = fixtureBytes(field, 2, []byte(label.Value))
			frame = fixtureBytes(frame, 1, field)
		}
		if len(row.points) == 0 {
			scalar = fixtureBytes(scalar, 2, frame)
		} else {
			frame = fixtureBytes(frame, 6, testXORChunks(t, row.points, 64))
		}
		xor = fixtureBytes(xor, 2, frame)
	}
	xor = append(xor, 0x20, 1)
	limit := int64(len(xor))
	if limit >= int64(len(scalar)) {
		t.Fatal("test requires a byte limit between the two decoded body lengths")
	}
	query := engineRouteRequest{endpoint: "query", params: url.Values{
		"query": {"sum by (persona) (sum_over_time(increase(" + metric + "[2m])[86400s:2m]))"},
		"time":  {"120"},
	}}
	run := func(limit int64, body []byte, chunks, capabilities string) *httptest.ResponseRecorder {
		t.Helper()
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/prom/v1/select" || r.Header.Get("X-Prom-Select-Chunks") != selectXORSourceSeriesMode ||
				r.Header.Get("X-Prom-Select-Metadata") != "chunks" {
				t.Errorf("unexpected Select offer: %s %v", r.URL.Path, r.Header)
			}
			w.Header().Set("Content-Type", promwire.ContentType)
			if chunks != "" {
				w.Header().Set("X-Prom-Select-Chunks", chunks)
			}
			if capabilities != "" {
				w.Header().Set(selectCapabilitiesHeader, capabilities)
			}
			w.Header().Set("Content-Encoding", "gzip")
			writer := gzip.NewWriter(w)
			_, _ = writer.Write(body)
			if err := writer.Close(); err != nil {
				t.Error(err)
			}
		}))
		defer srv.Close()
		api := newHTTPSFixtureAPI(t, srv, HTTPSBackendOptions{MaxResponseBytes: limit}, 0, FrontendOptions{Engine: "strict"})
		mux := http.NewServeMux()
		api.RegisterQueries(mux, "")
		return query.serve(mux)
	}
	const source = "source-series"
	baseline := run(int64(len(scalar)), scalar, "", source)
	if baseline.Code != http.StatusOK || !strings.Contains(baseline.Body.String(), `"persona":"west"`) ||
		!strings.Contains(baseline.Body.String(), `"persona":"east"`) {
		t.Fatalf("legacy scalar baseline: HTTP %d %s", baseline.Code, baseline.Body)
	}
	if got := run(limit, xor, selectXORSourceSeriesMode, source); got.Code != baseline.Code || got.Body.String() != baseline.Body.String() {
		t.Fatalf("XOR returned HTTP %d %s, want HTTP %d %s", got.Code, got.Body, baseline.Code, baseline.Body)
	}
	const oversize = `{"status":"error","errorType":"internal","error":"expanding series: HTTPS backend response exceeds the byte limit"}`
	for _, tc := range []struct {
		name       string
		limit      int64
		body       []byte
		chunks     string
		capability string
		want       string
	}{
		{"XOR one byte over", limit - 1, xor, selectXORSourceSeriesMode, source, oversize},
		{"old backend over", limit, scalar, "", source, oversize},
		{"missing acknowledgment", limit, xor, "", source, "unsupported select response version"},
		{"missing preservation", limit, xor, selectXORSourceSeriesMode, "", "unsupported select response version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := run(tc.limit, tc.body, tc.chunks, tc.capability)
			if got.Code != http.StatusInternalServerError || !strings.Contains(got.Body.String(), tc.want) {
				t.Fatalf("HTTP %d %s, want HTTP 500 containing %s", got.Code, got.Body, tc.want)
			}
		})
	}
}
