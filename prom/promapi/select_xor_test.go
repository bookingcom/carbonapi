package promapi

import (
	"compress/gzip"
	"encoding/binary"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestStrictSelectNegotiatesXORWithinResponseLimit(t *testing.T) {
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
