package promapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

func sourceFloatChunk(t *testing.T, start int64, count int) prompb.Chunk {
	t.Helper()
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < int64(count); i++ {
		ts := start + 2*i
		app.Append(0, ts, float64(ts))
	}
	return prompb.Chunk{MinTimeMs: start, MaxTimeMs: start + 2*int64(count-1), Type: prompb.Chunk_XOR, Data: c.Bytes()}
}

func sourceSelectBody(t *testing.T, rows ...prompb.ChunkedSeries) []byte {
	t.Helper()
	body := []byte{0x08, prom.SelectSourceChunksVersion}
	for _, row := range rows {
		data, err := row.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		body = protowire.AppendBytes(append(body, 0x12), data)
	}
	return append(body, 0x20, 1)
}

func parseSourceReadFrames(t *testing.T, body []byte) []prompb.ChunkedReadResponse {
	t.Helper()
	var frames []prompb.ChunkedReadResponse
	for len(body) != 0 {
		n, size := binary.Uvarint(body)
		if size <= 0 || uint64(len(body)-size) < n+4 {
			t.Fatal("invalid chunked read envelope")
		}
		body = body[size+4:]
		var frame prompb.ChunkedReadResponse
		if err := frame.Unmarshal(body[:n]); err != nil {
			t.Fatal(err)
		}
		if len(frame.ChunkedSeries) != 1 {
			t.Fatalf("frame contains %d series", len(frame.ChunkedSeries))
		}
		frames = append(frames, frame)
		body = body[n:]
	}
	return frames
}

func TestSourceReadMergesAndReencodes(t *testing.T) {
	histograms := readFixture(false)[1].Histograms
	histograms[0].Timestamp, histograms[1].Timestamp = 1500, 1600
	hist := (&series{labels: labels.FromStrings("__name__", "source"), samples: []promwire.Sample{
		{Timestamp: 1500, Histogram: &histograms[0]}, {Timestamp: 1600, Histogram: &histograms[1]},
	}})
	encoded := storage.NewSeriesToChunkEncoder(hist).Iterator(nil)
	first := sourceFloatChunk(t, 1000, 60)
	second := sourceFloatChunk(t, 1120, 61)
	chunks := []prompb.Chunk{first, first, second}
	for encoded.Next() {
		c := encoded.At()
		chunks = append(chunks, prompb.Chunk{MinTimeMs: c.MinTime, MaxTimeMs: c.MaxTime,
			Type: prompb.Chunk_Encoding(c.Chunk.Encoding()), Data: c.Chunk.Bytes()})
	}
	if err := encoded.Err(); err != nil {
		t.Fatal(err)
	}
	row := prompb.ChunkedSeries{Labels: []prompb.Label{{Name: "__name__", Value: "source"}}, Chunks: chunks}
	empty, body := sourceSelectBody(t), sourceSelectBody(t, row)
	var calls atomic.Int32
	mux := routedReadTestAPI(t, QueryLimits{MaxSamples: 123}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(prom.SelectChunksHeader); got != prom.SelectSourceChunksMode {
			t.Errorf("chunk offer = %q", got)
		}
		w.Header().Set("Content-Type", promwire.ContentType)
		w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
		if calls.Add(1) == 1 {
			w.Write(empty)
			return
		}
		got, err := io.ReadAll(r.Body)
		want := promwire.EncodeSelectRequest(promwire.SelectRequest{Tenant: "demo", Start: 1001, End: 1600,
			Matchers: []promwire.Matcher{{Name: "__name__", Value: "source", Type: "=~"}}})
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("Select did not use independent positive hints: %x, %v", got, err)
		}
		w.Write(body)
	}))
	query := fixtureQuery(1000, 1600, "source")
	query.Hints = &prompb.ReadHints{StartMs: 1001, EndMs: -1}
	req := encodeReadFixture(t, &prompb.ReadRequest{
		Queries:               []*prompb.Query{fixtureQuery(1, 2, "absent"), query},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS},
	})
	w := invokeRead(mux, "/api/v1/read", req, "identity")
	if w.Code != 200 || calls.Load() != 2 {
		t.Fatalf("response %d, backend calls %d", w.Code, calls.Load())
	}
	frames := parseSourceReadFrames(t, w.Body.Bytes())
	if len(frames) != 1 || frames[0].QueryIndex != 1 {
		t.Fatalf("unexpected frames: %v", frames)
	}
	got := frames[0].ChunkedSeries[0].Chunks
	want := []prompb.Chunk{sourceFloatChunk(t, 1000, 120), sourceFloatChunk(t, 1240, 1), chunks[3], chunks[4]}
	if len(got) != len(want) {
		t.Fatalf("encoded %d chunks, want %d", len(got), len(want))
	}
	for i, c := range got {
		expected := want[i]
		if c.MinTimeMs != expected.MinTimeMs || c.MaxTimeMs != expected.MaxTimeMs || c.Type != expected.Type ||
			!bytes.Equal(c.Data, expected.Data) {
			t.Errorf("chunk %d differs: %v, want %v", i, c, expected)
		}
	}
	decodeRemoteResponse(t, w.Header(), w.Body.Bytes(), 2)
}

func TestSourceReadGapAndSampleBudget(t *testing.T) {
	chunk := sourceFloatChunk(t, 1000, 2)
	body := sourceSelectBody(t, prompb.ChunkedSeries{
		Labels: []prompb.Label{{Name: "__name__", Value: "gap"}}, Chunks: []prompb.Chunk{chunk},
	})
	mux := routedReadTestAPI(t, QueryLimits{MaxSamples: 1}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", promwire.ContentType)
		w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
		w.Write(body)
	}))
	for _, tc := range []struct {
		name       string
		start, end int64
		status     int
	}{
		{"gap", 1001, 1001, 200},
		{"one sample", 1002, 1002, 200},
		{"over budget", 1000, 1002, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := encodeReadFixture(t, &prompb.ReadRequest{Queries: []*prompb.Query{fixtureQuery(tc.start, tc.end, "gap")},
				AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS}})
			w := invokeRead(mux, "/api/v1/read", req, "identity")
			if w.Code != tc.status {
				t.Fatalf("response %d, want %d", w.Code, tc.status)
			}
			if tc.status == 200 {
				got := decodeRemoteResponse(t, w.Header(), w.Body.Bytes(), 1)
				if len(got.Results[0].Timeseries) != 1 || len(got.Results[0].Timeseries[0].Samples) != 2 {
					t.Fatalf("selected gap chunk lost samples: %v", got)
				}
			}
		})
	}
}

func TestShardedSourceReadChunks(t *testing.T) {
	first := sourceFloatChunk(t, 1000, 117)
	z := sourceFloatChunk(t, 1000, 3)
	a := sourceChunkRow("a", first, sourceFloatChunk(t, 1234, 63))
	b := sourceChunkRow("a", sourceFloatChunk(t, 1340, 50), sourceFloatChunk(t, 1440, 60))
	// Chunks from both shards overlap on the wide read. The narrow read
	// selects a whole chunk even though there are no samples in its window.
	mux := routedReadTestAPI(t, QueryLimits{MaxSamples: 293, MaxFetchedSeries: 2},
		shardedSourceHandler(t, sourceSelectBody(t, a), sourceSelectBody(t, sourceChunkRow("a", first))),
		shardedSourceHandler(t, sourceSelectBody(t, b, sourceChunkRow("z", z)), sourceSelectBody(t, sourceChunkRow("z", z))),
	)
	req := encodeReadFixture(t, &prompb.ReadRequest{
		Queries:               []*prompb.Query{fixtureQuery(1, 1, ".*"), fixtureQuery(1001, 1001, ".*"), fixtureQuery(1000, 1558, ".*")},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS},
	})
	// Include an empty query to pin the query index in the emitted frames.
	w := invokeRead(mux, "/api/v1/read", req, "identity")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	aGap, zRow := sourceChunkRow("a", first), sourceChunkRow("z", z)
	aWide := sourceChunkRow("a", sourceFloatChunk(t, 1000, 120), sourceFloatChunk(t, 1240, 120), sourceFloatChunk(t, 1480, 40))
	want := []prompb.ChunkedReadResponse{
		{QueryIndex: 1, ChunkedSeries: []*prompb.ChunkedSeries{&aGap}},
		{QueryIndex: 1, ChunkedSeries: []*prompb.ChunkedSeries{&zRow}},
		{QueryIndex: 2, ChunkedSeries: []*prompb.ChunkedSeries{&aWide}},
		{QueryIndex: 2, ChunkedSeries: []*prompb.ChunkedSeries{&zRow}},
	}
	if got := parseSourceReadFrames(t, w.Body.Bytes()); !reflect.DeepEqual(got, want) {
		t.Fatalf("streamed frames differ: got %v, want %v", got, want)
	}
	decodeRemoteResponse(t, w.Header(), w.Body.Bytes(), 3)
}

func sourceChunkRow(name string, chunks ...prompb.Chunk) prompb.ChunkedSeries {
	return prompb.ChunkedSeries{Labels: []prompb.Label{{Name: "__name__", Value: name}}, Chunks: chunks}
}

func shardedSourceHandler(t *testing.T, wide, gap []byte) http.HandlerFunc {
	t.Helper()
	empty := sourceSelectBody(t)
	wireQuery := func(start, end int64) []byte {
		return promwire.EncodeSelectRequest(promwire.SelectRequest{
			Tenant: "demo", Start: start, End: end,
			Matchers: []promwire.Matcher{{Name: "__name__", Value: ".*", Type: "=~"}},
		})
	}
	wideQuery, gapQuery, edgeQuery := wireQuery(1000, 1558), wireQuery(1001, 1001), wireQuery(1001, 1002)
	return func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(prom.SelectChunksHeader); got != prom.SelectSourceChunksMode {
			t.Errorf("source offer = %q", got)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", promwire.ContentType)
		w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
		switch {
		case bytes.Equal(body, wideQuery):
			w.Write(wide)
		case bytes.Equal(body, gapQuery), bytes.Equal(body, edgeQuery):
			w.Write(gap)
		default:
			w.Write(empty)
		}
	}
}

func TestShardedSourceReadLimits(t *testing.T) {
	handler := func(name string, acceptSource bool) http.HandlerFunc {
		source := sourceSelectBody(t, sourceChunkRow(name, sourceFloatChunk(t, 1000, 3)))
		// In the limit-rejection query only timestamp 1002 is in range.
		label := protowire.AppendString([]byte{0x0a}, "__name__")
		label = protowire.AppendString(append(label, 0x12), name)
		row := protowire.AppendBytes([]byte{0x0a}, label)
		row = protowire.AppendBytes(append(row, 0x1a), protowire.AppendVarint(nil, protowire.EncodeZigZag(1002)))
		row = protowire.AppendBytes(append(row, 0x22), binary.LittleEndian.AppendUint64(nil, math.Float64bits(1002)))
		bounded := protowire.AppendBytes([]byte{0x08, 3, 0x12}, row)
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", promwire.ContentType)
			if acceptSource && r.Header.Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode {
				w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
				w.Write(source)
				return
			}
			w.Write(bounded)
		}
	}
	for _, tc := range []struct {
		name   string
		limits QueryLimits
		status int
	}{
		{"charge two in-window samples", QueryLimits{MaxSamples: 2, MaxFetchedSeries: 2}, 200},
		{"exceed sample budget across shards", QueryLimits{MaxSamples: 1}, 422},
		{"exceed series budget across shards", QueryLimits{MaxFetchedSeries: 1}, 400},
		{"both budgets exceeded", QueryLimits{MaxSamples: 1, MaxFetchedSeries: 1}, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := routedReadTestAPI(t, tc.limits, handler("a", true), handler("z", true))
			queries := []*prompb.Query{fixtureQuery(1001, 1002, ".*")}
			if tc.status == http.StatusOK {
				queries = append([]*prompb.Query{fixtureQuery(1001, 1001, ".*")}, queries...)
			}
			req := encodeReadFixture(t, &prompb.ReadRequest{
				Queries:               queries,
				AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS},
			})
			got := invokeRead(mux, "/api/v1/read", req, "identity")
			if got.Code != tc.status {
				t.Fatalf("status %d, want %d", got.Code, tc.status)
			}
			if tc.status != http.StatusOK {
				bounded := routedReadTestAPI(t, tc.limits, handler("a", false), handler("z", false))
				want := invokeRead(bounded, "/api/v1/read", req, "identity")
				if got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
					t.Fatalf("got %d %q, want %d %q", got.Code, got.Body, want.Code, want.Body)
				}
				return
			}
			response := decodeRemoteResponse(t, got.Header(), got.Body.Bytes(), 2)
			for i, result := range response.Results {
				if len(result.Timeseries) != 2 || len(result.Timeseries[0].Samples) != 3 ||
					len(result.Timeseries[1].Samples) != 3 {
					t.Fatalf("query %d: unexpected whole chunks %v", i, result)
				}
			}
		})
	}
}

func TestShardedSourceReadChunkByteBudget(t *testing.T) {
	body := sourceSelectBody(t, sourceChunkRow("a", sourceFloatChunk(t, 1000, 3)))
	req := encodeReadFixture(t, &prompb.ReadRequest{
		Queries:               []*prompb.Query{fixtureQuery(1001, 1001, ".*")},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS},
	})
	for _, tc := range []struct {
		name      string
		cap       int64
		declines  bool
		wantCode  int
		wantCalls int32
	}{
		{"below", 33, false, 400, 0},
		{"at", 34, false, 200, 0},
		{"above", 35, false, 200, 0},
		{"decline at cap", 34, true, 200, 2},
		{"decline below cap", 33, true, 400, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var offers, ordinary atomic.Int32
			peer := func(declines bool) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					if got := r.Header.Get(selectChunkBytesHeader); got != strconv.FormatInt(tc.cap, 10) {
						t.Errorf("chunk byte limit header = %q, want %d", got, tc.cap)
					}
					w.Header().Set("Content-Type", promwire.ContentType)
					if r.Header.Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode {
						offers.Add(1)
						if !declines {
							w.Header().Set(selectChunkBytesHeader, "17")
							w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
							w.Write(body)
							return
						}
					} else {
						ordinary.Add(1)
					}
					w.Header().Set(selectChunkBytesHeader, "17")
					w.Write([]byte{0x08, 3})
				}
			}
			mux := routedReadTestAPI(t, QueryLimits{MaxFetchedChunkBytes: tc.cap}, peer(false), peer(tc.declines))
			got := invokeRead(mux, "/api/v1/read", req, "identity")
			if got.Code != tc.wantCode || offers.Load() != 2 || ordinary.Load() != tc.wantCalls {
				t.Fatalf("got status %d, body %q, %d source offers, %d ordinary calls", got.Code, got.Body, offers.Load(), ordinary.Load())
			}
			switch {
			case tc.wantCode == 400:
				want := (fetchedChunkBytesLimitError{limit: tc.cap}).Error() + "\n"
				if got.Body.String() != want {
					t.Fatalf("got %q, want %q", got.Body, want)
				}
			case tc.declines:
				if got.Body.Len() != 0 {
					t.Fatalf("fallback should have returned the bounded result: %x", got.Body.Bytes())
				}
			default:
				result := decodeRemoteResponse(t, got.Header(), got.Body.Bytes(), 1)
				if rows := result.Results[0].Timeseries; len(rows) != 1 || len(rows[0].Samples) != 3 {
					t.Fatalf("expected one merged whole chunk: %v", result)
				}
			}
		})
	}
}

func TestShardedSourceReadBackendLimit(t *testing.T) {
	row := sourceChunkRow("a", sourceFloatChunk(t, 1000, 3))
	source := sourceSelectBody(t, row)
	label := protowire.AppendString([]byte{0x0a}, "__name__")
	label = protowire.AppendString(append(label, 0x12), "a")
	boundedRow := protowire.AppendBytes([]byte{0x0a}, label)
	var deltas, values []byte
	for _, delta := range []int64{1000, 2, 2} {
		deltas = protowire.AppendVarint(deltas, protowire.EncodeZigZag(delta))
	}
	for _, value := range []float64{1000, 1002, 1004} {
		values = binary.LittleEndian.AppendUint64(values, math.Float64bits(value))
	}
	boundedRow = protowire.AppendBytes(append(boundedRow, 0x1a), deltas)
	boundedRow = protowire.AppendBytes(append(boundedRow, 0x22), values)
	bounded := protowire.AppendBytes([]byte{0x08, 3, 0x12}, boundedRow)
	req := encodeReadFixture(t, &prompb.ReadRequest{
		Queries:               []*prompb.Query{fixtureQuery(1000, 1004, ".*")},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS},
	})
	const samples = "query processing would load too many samples into memory in query execution\n"
	for _, tc := range []struct {
		name, diagnostic, source, wantBody string
		limit, wantCode                    int
		earlierOrdinary                    int32
	}{
		{"head chunk cap", "max_fetched_chunks_per_query (limit: 2)", "head", fetchedChunksLimitError(2).Error() + "\n", 4, 400, 0},
		{"store chunk cap", "max_fetched_chunks_per_query (limit: 2)", "store", (storeGatewayLimitError{fetchedChunksLimitError(2), -1}).Error() + "\n", 4, 500, 0},
		{"owner sample cap", "max_samples_per_query (limit: 2)", "store", samples, 4, 422, 0},
		{"earlier frontend sample cap", "max_fetched_chunks_per_query (limit: 2)", "head", samples, 1, 422, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var earlierOrdinary, rejectedOrdinary atomic.Int32
			first := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", promwire.ContentType)
				if r.Header.Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode {
					w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
					w.Write(source)
				} else {
					earlierOrdinary.Add(1)
					w.Write(bounded)
				}
			})
			second := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(prom.SelectChunksHeader) != prom.SelectSourceChunksMode {
					rejectedOrdinary.Add(1)
				}
				w.Header().Set(selectLimitSourceHeader, tc.source)
				http.Error(w, "per-tenant limit exceeded: "+tc.diagnostic, http.StatusBadRequest)
			})
			mux := routedReadTestAPI(t, QueryLimits{MaxSamples: tc.limit}, first, second)
			got := invokeRead(mux, "/api/v1/read", req, "identity")
			if got.Code != tc.wantCode || got.Body.String() != tc.wantBody {
				t.Fatalf("got %d %q, want %d %q", got.Code, got.Body, tc.wantCode, tc.wantBody)
			}
			if earlierOrdinary.Load() != tc.earlierOrdinary || rejectedOrdinary.Load() != 0 {
				t.Fatalf("unexpected ordinary requests: first=%d, rejected=%d", earlierOrdinary.Load(), rejectedOrdinary.Load())
			}
		})
	}
}

func TestSourceReadDeclineAndErrorFallback(t *testing.T) {
	fixture := readFixture(true)[:1]
	query := fixtureQuery(1000, 4000, "demo_float")
	request := encodeReadFixture(t, &prompb.ReadRequest{Queries: []*prompb.Query{query},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS}})
	reference := fixtureReadAPI(t, fixture, QueryLimits{}, query)
	want := invokeRead(reference, "/api/v1/read", request, "identity")
	row := prompb.ChunkedSeries{Labels: fixture[0].Labels}
	row.Chunks = []prompb.Chunk{sourceFloatChunk(t, 1000, 1)}
	for _, tc := range []struct {
		name   string
		source []byte
		status int
		calls  int32
	}{
		{"decline", nil, http.StatusOK, 1},
		{"old peer rejects offer", nil, http.StatusBadRequest, 2},
		{"truncated source", sourceSelectBody(t, row)[:3], http.StatusOK, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			mux := routedReadTestAPI(t, QueryLimits{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n == 1 {
					if got := r.Header.Get(prom.SelectChunksHeader); got != prom.SelectSourceChunksMode ||
						r.Header.Get(prom.SelectMetadataHeader) != "" {
						t.Errorf("first offer %q with headers %v", got, r.Header)
					}
					if tc.status != http.StatusOK {
						http.Error(w, "unsupported option", tc.status)
						return
					}
					if tc.source != nil {
						w.Header().Set("Content-Type", promwire.ContentType)
						w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
						w.Write(tc.source)
						return
					}
				} else if got := r.Header.Get(prom.SelectChunksHeader); got != "xor" {
					t.Errorf("legacy offer %q", got)
				}
				// Return the ordinary Select rows a declining peer sends.
				var deltas, values []byte
				var previous int64
				for _, sample := range fixture[0].Samples {
					deltas = protowire.AppendVarint(deltas, protowire.EncodeZigZag(sample.Timestamp-previous))
					values = binary.LittleEndian.AppendUint64(values, math.Float64bits(sample.Value))
					previous = sample.Timestamp
				}
				label, err := row.Labels[0].Marshal()
				if err != nil {
					t.Error(err)
					return
				}
				frame := protowire.AppendBytes([]byte{0x0a}, label)
				frame = protowire.AppendBytes(append(frame, 0x1a), deltas)
				frame = protowire.AppendBytes(append(frame, 0x22), values)
				w.Header().Set("Content-Type", promwire.ContentType)
				w.Write(protowire.AppendBytes([]byte{0x08, 3, 0x12}, frame))
			}))
			got := invokeRead(mux, "/api/v1/read", request, "identity")
			if got.Code != 200 || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) || calls.Load() != tc.calls {
				t.Fatalf("fallback status %d, exact %t, calls %d, want %d", got.Code,
					bytes.Equal(got.Body.Bytes(), want.Body.Bytes()), calls.Load(), tc.calls)
			}
		})
	}
}

func TestSourceReadFrameSplitAndCancel(t *testing.T) {
	raw := sourceFloatChunk(t, 1000, 121)
	c, err := chunkenc.FromData(chunkenc.EncXOR, raw.Data)
	if err != nil {
		t.Fatal(err)
	}
	s := &sourceChunkSeries{labels: labels.FromStrings("__name__", "large_label", "key", string(make([]byte, readFrameBytes))),
		iterables: []chunkenc.Iterable{c}}
	var frames []prompb.ChunkedReadResponse
	write := func(body []byte) error {
		var frame prompb.ChunkedReadResponse
		if err := frame.Unmarshal(body); err != nil {
			return err
		}
		frames = append(frames, frame)
		return nil
	}
	var framesBuffer readFrameBuffer
	if err := framesBuffer.streamReadSeries(t.Context(), write, 3, s, math.MinInt64, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if len(frames) != 2 {
		t.Fatalf("wrote %d frames, want 2", len(frames))
	}
	builder := labels.NewScratchBuilder(2)
	for _, frame := range frames {
		if frame.QueryIndex != 3 || len(frame.ChunkedSeries) != 1 || len(frame.ChunkedSeries[0].Chunks) != 1 ||
			!labels.Equal(frame.ChunkedSeries[0].ToLabels(&builder, nil), s.Labels()) {
			t.Fatal("frame did not retain the series and query index")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = framesBuffer.streamReadSeries(ctx, func([]byte) error {
		t.Fatal("wrote a frame after cancellation")
		return nil
	}, 0, s, 1001, 1001)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context cancellation", err)
	}
}

func TestRemoteReadChunkByteBoundary(t *testing.T) {
	const rejection = "the query exceeded the aggregated chunks size limit (limit: 33 bytes) (err-mimir-max-chunks-bytes-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-chunk-bytes-per-query, or contact your service administrator.\n"
	query := fixtureQuery(1000, 1000, "demo_float")
	for _, tc := range []struct {
		name        string
		stream      bool
		declines    bool
		bothSources bool
	}{
		{name: "samples"},
		{name: "source chunks", stream: true},
		{name: "legacy chunks", stream: true, declines: true},
		{name: "both sources", stream: true, bothSources: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &prompb.ReadRequest{Queries: []*prompb.Query{query}}
			if tc.stream {
				request.AcceptedResponseTypes = []prompb.ReadRequest_ResponseType{prompb.ReadRequest_STREAMED_XOR_CHUNKS}
			}
			body := encodeReadFixture(t, request)
			for _, cap := range []int64{33, 34, 35} {
				mux := routedReadTestAPI(t, QueryLimits{MaxFetchedChunkBytes: cap}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if got := r.Header.Get(selectChunkBytesHeader); got != strconv.FormatInt(cap, 10) {
						t.Errorf("chunk byte limit header = %q, want %d", got, cap)
					}
					source := r.Header.Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode
					if source && tc.declines {
						http.Error(w, "unsupported option", http.StatusBadRequest)
						return
					}
					if cap < 34 {
						if tc.bothSources {
							w.Header().Set(selectLimitSourceHeader, "head,store")
						}
						http.Error(w, "per-tenant limit exceeded: max_fetched_chunk_bytes_per_query (limit: 33)", http.StatusBadRequest)
						return
					}
					w.Header().Set("Content-Type", promwire.ContentType)
					w.Header().Set(selectChunkBytesHeader, "34")
					if source {
						w.Header().Set(prom.SelectChunksHeader, prom.SelectSourceChunksMode)
						_, _ = w.Write(sourceSelectBody(t))
						return
					}
					_, _ = w.Write([]byte{8, 1})
				}))
				got := invokeRead(mux, "/prometheus/api/v1/read", body, "identity")
				switch {
				case cap == 33:
					want := rejection
					if tc.bothSources {
						want = "2 errors: " + strings.TrimSuffix(rejection, "\n") + "; " + rejection
					}
					if got.Code != 400 || got.Body.String() != want {
						t.Fatalf("cap 33: %d %q", got.Code, got.Body)
					}
				case tc.stream:
					if got.Code != 200 || got.Body.Len() != 0 {
						t.Fatalf("cap %d: %d %x", cap, got.Code, got.Body.Bytes())
					}
				default:
					if got.Code != 200 || !bytes.Equal(got.Body.Bytes(), []byte{2, 4, 10, 0}) {
						t.Fatalf("cap %d: %d %x", cap, got.Code, got.Body.Bytes())
					}
				}
			}
		})
	}
}
