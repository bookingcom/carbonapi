package promapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/remote"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

const readRequestLimit = 1 << 20
const readFrameBytes = 1 << 20
const streamedReadContentType = "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse"

func decodeReadRequest(r io.Reader, contentLength int64) (*prompb.ReadRequest, error) {
	if contentLength > readRequestLimit {
		return nil, fmt.Errorf("the request has been rejected because its size of %d bytes (compressed) exceeds the limit of %d bytes", contentLength, readRequestLimit)
	}
	compressed, err := io.ReadAll(io.LimitReader(r, readRequestLimit+1))
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	if len(compressed) > readRequestLimit {
		return nil, fmt.Errorf("the request has been rejected because its size exceeds the limit of %d bytes", readRequestLimit)
	}
	n, err := snappy.DecodedLen(compressed)
	if err != nil {
		return nil, fmt.Errorf("getting snappy decoded length: %w", err)
	}
	if n > readRequestLimit {
		return nil, fmt.Errorf("the request has been rejected because its size of %d bytes (uncompressed) exceeds the limit of %d bytes", n, readRequestLimit)
	}
	data, err := snappy.Decode(nil, compressed)
	if err != nil {
		return nil, fmt.Errorf("decompress snappy: %w", err)
	}
	var req prompb.ReadRequest
	if err := req.Unmarshal(data); err != nil {
		return nil, err
	}
	return &req, nil
}

func readResponseType(accepted []prompb.ReadRequest_ResponseType) (prompb.ReadRequest_ResponseType, error) {
	if len(accepted) == 0 {
		return prompb.ReadRequest_SAMPLES, nil
	}
	for _, typ := range accepted {
		if typ == prompb.ReadRequest_SAMPLES || typ == prompb.ReadRequest_STREAMED_XOR_CHUNKS {
			return typ, nil
		}
	}
	return 0, fmt.Errorf("server does not support any of the requested response types: %v; supported: map[SAMPLES:{} STREAMED_XOR_CHUNKS:{}]", accepted)
}

func readMatchers(ms []*prompb.LabelMatcher) ([]*labels.Matcher, error) {
	out := make([]*labels.Matcher, 0, len(ms))
	for _, m := range ms {
		if m == nil || m.Type < prompb.LabelMatcher_EQ || m.Type > prompb.LabelMatcher_NRE {
			return nil, errors.New("invalid label matcher type")
		}
		matcher, err := labels.NewMatcher(labels.MatchType(m.Type), m.Name, m.Value)
		if err != nil {
			return nil, err
		}
		out = append(out, matcher)
	}
	return out, nil
}

func (a *API) read(w http.ResponseWriter, r *http.Request, frontend bool) {
	if r.Method != http.MethodPost {
		if frontend {
			w.WriteHeader(http.StatusMethodNotAllowed)
		} else {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}
	if frontend && r.Header.Get(TenantHeader) == "" {
		writeFrontendResponse(w, r, writeMissingTenant)
		return
	}
	tenant, ok := a.authorizedTenant(r)
	if !ok {
		writeUnauthorized(w)
		return
	}
	w.Header().Add("Vary", "Accept-Encoding")
	ctx, cancel := context.WithTimeout(r.Context(), a.limits.defaults().Timeout)
	defer cancel()
	req, err := decodeReadRequest(r.Body, r.ContentLength)
	if err != nil {
		if frontend {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		} else {
			writeError(w, http.StatusBadRequest, "bad_data", err)
		}
		return
	}
	format, err := readResponseType(req.AcceptedResponseTypes)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cutoff := a.retentionCutoff(frontend, tenant, nil)
	lookback := a.queryLookbackCutoff()
	matchers := make([][]*labels.Matcher, len(req.Queries))
	for i, query := range req.Queries {
		if query == nil || query.EndTimestampMs < query.StartTimestampMs {
			http.Error(w, "invalid query time range", http.StatusBadRequest)
			return
		}
		matchers[i], err = readMatchers(query.Matchers)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !cutoff.IsZero() {
			clampRemoteRead(query, cutoff.UnixMilli())
		}
		if !lookback.IsZero() {
			if query.EndTimestampMs < lookback.UnixMilli() {
				query.StartTimestampMs, query.EndTimestampMs = 1, 0
				query.Hints = nil
				continue
			}
			clampRemoteRead(query, lookback.UnixMilli())
		}
		span := time.UnixMilli(query.EndTimestampMs).Sub(time.UnixMilli(query.StartTimestampMs))
		if err := a.limits.validateTotalLength(span); err != nil {
			if frontend {
				var selector []string
				for _, matcher := range matchers[i] {
					selector = append(selector, matcher.String())
				}
				writeError(w, http.StatusBadRequest, "bad_data",
					fmt.Errorf("remote read error (matchers_%d: {%s}): %w", i, strings.Join(selector, ","), err))
			} else {
				writeReadError(w, err)
			}
			return
		}
		if err := a.limits.validateReadRange(query.StartTimestampMs, query.EndTimestampMs); err != nil {
			writeReadError(w, err)
			return
		}
	}
	release, err := a.admission.acquire(ctx, tenant)
	if err != nil {
		switch {
		case errors.Is(err, errQueryQueueFull):
			writeAdmissionError(w, err, false)
		case errors.Is(err, context.DeadlineExceeded):
			http.Error(w, queuedQueryTimeout, http.StatusServiceUnavailable)
		default:
			writeReadError(w, err)
		}
		return
	}
	defer release()
	remaining := a.limits.defaults().MaxSamples
	if a.engineMode == "strict" {
		// The strict evaluator does not use the Prometheus engine sample cap.
		// Keep the default Remote Read safety budget independent of that flag.
		remaining = maxSamples
	}
	q := queryable{tenant: tenant, backends: a.backends, limits: a.limits,
		remoteRead: true, readSamplesLeft: &remaining, mimirQueryEngine: a.engineMode == "strict"}
	if format == prompb.ReadRequest_STREAMED_XOR_CHUNKS {
		q.readXOR = true
		q.readBatch = len(req.Queries) > 1
		serveReadStream(w, r.WithContext(ctx), q, req, matchers)
		return
	}
	resp := prompb.ReadResponse{Results: make([]*prompb.QueryResult, len(req.Queries))}
	for i, query := range req.Queries {
		result := &prompb.QueryResult{}
		err = selectRead(ctx, q, query, matchers[i], func(s storage.Series, mint, maxt int64) error {
			ts, err := readSampleSeries(ctx, s, mint, maxt)
			if err == nil {
				result.Timeseries = append(result.Timeseries, ts)
			}
			return err
		})
		if err != nil {
			writeReadError(w, err)
			return
		}
		resp.Results[i] = result
	}
	data, err := resp.Marshal()
	if err != nil {
		writeReadError(w, err)
		return
	}
	encoded := snappy.Encode(nil, data)
	if err := ctx.Err(); err != nil {
		writeReadError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.Header().Set("Content-Encoding", "snappy")
	_, _ = w.Write(encoded)
}

func selectRead(ctx context.Context, q queryable, query *prompb.Query, matchers []*labels.Matcher, emit func(storage.Series, int64, int64) error) error {
	mint, maxt := query.StartTimestampMs, query.EndTimestampMs
	if hints := query.Hints; hints != nil {
		if hints.StartMs > 0 {
			mint = hints.StartMs
		}
		if hints.EndMs > 0 {
			maxt = hints.EndMs
		}
	}
	if mint > maxt {
		return nil
	}
	if err := q.limits.validateReadRange(mint, maxt); err != nil {
		return err
	}
	qr, err := q.Querier(mint, maxt)
	if err != nil {
		return err
	}
	defer qr.Close()
	ss := qr.Select(ctx, true, nil, matchers...)
	for ss.Next() {
		if err := emit(ss.At(), mint, maxt); err != nil {
			return err
		}
	}
	return ss.Err()
}

func readSampleSeries(ctx context.Context, s storage.Series, mint, maxt int64) (*prompb.TimeSeries, error) {
	ts := &prompb.TimeSeries{Labels: prompb.FromLabels(s.Labels(), nil)}
	it := s.Iterator(nil)
	for typ := it.Seek(mint); typ != chunkenc.ValNone; typ = it.Next() {
		t := it.AtT()
		if t > maxt {
			break
		}
		if (len(ts.Samples)+len(ts.Histograms))%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		switch typ {
		case chunkenc.ValFloat:
			_, v := it.At()
			ts.Samples = append(ts.Samples, prompb.Sample{Timestamp: t, Value: v})
		case chunkenc.ValHistogram:
			_, h := it.AtHistogram(nil)
			ts.Histograms = append(ts.Histograms, prompb.FromIntHistogram(t, h))
		case chunkenc.ValFloatHistogram:
			_, h := it.AtFloatHistogram(nil)
			ts.Histograms = append(ts.Histograms, prompb.FromFloatHistogram(t, h))
		}
	}
	return ts, it.Err()
}

func writeReadError(w http.ResponseWriter, err error) {
	if failure, ok := historySelectFailure(err); ok {
		http.Error(w, failure.Error(), http.StatusInternalServerError)
		return
	}
	code := http.StatusInternalServerError
	var limit *queryLimitError
	var samples promql.ErrTooManySamples
	var fetched fetchedSeriesLimitError
	var chunks fetchedChunksLimitError
	var chunkBytes fetchedChunkBytesLimitError
	var status *selectHTTPError
	switch {
	case errors.As(err, &limit):
		code = limit.code
	case errors.As(err, &fetched), errors.As(err, &chunks), errors.As(err, &chunkBytes):
		code = http.StatusBadRequest
	case errors.As(err, &samples):
		code = http.StatusUnprocessableEntity
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &status) &&
		status.code == http.StatusGatewayTimeout && status.message == backendQueryTimeout:
		code, err = http.StatusServiceUnavailable, promql.ErrQueryTimeout("query execution")
	case errors.Is(err, context.Canceled):
		code = 499
	}
	http.Error(w, err.Error(), code)
}

func serveReadStream(w http.ResponseWriter, r *http.Request, q queryable, req *prompb.ReadRequest, matchers [][]*labels.Matcher) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "internal http.ResponseWriter does not implement http.Flusher interface", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", streamedReadContentType)
	var out io.Writer = w
	var compressed *encodingWriter
	if minimum := gzipMinimum(strings.Join(r.Header.Values("Accept-Encoding"), ",")); minimum != 0 {
		compressed = &encodingWriter{ResponseWriter: w, encoding: "gzip", minimum: minimum}
		out = compressed
	}
	var frames readFrameBuffer
	var started, source bool
	writeFrame := func(data []byte) error {
		first := !started
		started = true
		if err := remote.WriteFrame(out, data); err != nil {
			return err
		}
		// Send the first frame promptly. The HTTP writer can coalesce the
		// remaining source frames, including many small gap-only series.
		if compressed == nil && (first || !source) {
			flusher.Flush()
		}
		return nil
	}
	for i, query := range req.Queries {
		source = false
		err := selectRead(r.Context(), q, query, matchers[i], func(s storage.Series, mint, maxt int64) error {
			_, source = s.(*sourceChunkSeries)
			if source {
				// Select already applied the window to chunk membership.
				mint, maxt = math.MinInt64, math.MaxInt64
			}
			return frames.streamReadSeries(r.Context(), writeFrame, int64(i), s, mint, maxt)
		})
		if err != nil {
			if started {
				// A clean EOF would let a client accept an incomplete read.
				panic(http.ErrAbortHandler)
			}
			w.Header().Del("Content-Type")
			writeReadError(w, err)
			return
		}
		if source && compressed == nil {
			flusher.Flush()
		}
	}
	if compressed != nil {
		if err := compressed.finish(); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
	flusher.Flush()
}

type readBoundedSeries struct {
	storage.Series
	ctx        context.Context
	mint, maxt int64
}

func (s readBoundedSeries) Iterator(chunkenc.Iterator) chunkenc.Iterator {
	return &readBoundedIterator{Iterator: s.Series.Iterator(nil), ctx: s.ctx, mint: s.mint, maxt: s.maxt}
}

type readBoundedIterator struct {
	chunkenc.Iterator
	ctx        context.Context
	mint, maxt int64
	count      int
}

func (it *readBoundedIterator) Next() chunkenc.ValueType {
	if it.count%1024 == 0 && it.ctx.Err() != nil {
		return chunkenc.ValNone
	}
	var typ chunkenc.ValueType
	if it.count == 0 && it.mint != math.MinInt64 {
		typ = it.Iterator.Seek(it.mint)
	} else {
		typ = it.Iterator.Next()
	}
	it.count++
	if it.maxt != math.MaxInt64 && typ != chunkenc.ValNone && it.Iterator.AtT() > it.maxt {
		return chunkenc.ValNone
	}
	return typ
}

func (it *readBoundedIterator) Err() error {
	if it.ctx.Err() != nil {
		return it.ctx.Err()
	}
	return it.Iterator.Err()
}

type readFrameBuffer struct {
	labels []prompb.Label
	chunks []prompb.Chunk
	data   []byte
	iter   chunks.Iterator
}

func (b *readFrameBuffer) streamReadSeries(ctx context.Context, writeFrame func([]byte) error, index int64, s storage.Series, mint, maxt int64) error {
	b.labels = prompb.FromLabels(s.Labels(), b.labels)
	series := &prompb.ChunkedSeries{Labels: b.labels, Chunks: b.chunks}
	response := prompb.ChunkedReadResponse{QueryIndex: index, ChunkedSeries: []*prompb.ChunkedSeries{series}}
	budget := readFrameBytes
	for _, l := range series.Labels {
		budget -= l.Size()
	}
	remaining := budget
	// NewSeriesSetToChunkSet uses this same encoder for each merged series.
	iter := storage.NewSeriesToChunkEncoder(readBoundedSeries{Series: s, ctx: ctx, mint: mint, maxt: maxt}).Iterator(b.iter)
	b.iter = iter
	for next := iter.Next(); next; {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := iter.At()
		p := prompb.Chunk{MinTimeMs: chunk.MinTime, MaxTimeMs: chunk.MaxTime,
			Type: prompb.Chunk_Encoding(chunk.Chunk.Encoding()), Data: chunk.Chunk.Bytes()}
		series.Chunks = append(series.Chunks, p)
		remaining -= p.Size()
		next = iter.Next()
		if remaining > 0 && next {
			continue
		}
		size := response.Size()
		if cap(b.data) < size {
			b.data = make([]byte, size)
		} else {
			b.data = b.data[:size]
		}
		if _, err := response.MarshalToSizedBuffer(b.data); err != nil {
			return err
		}
		if err := writeFrame(b.data); err != nil {
			return err
		}
		clear(series.Chunks)
		series.Chunks = series.Chunks[:0]
		remaining = budget
	}
	b.chunks = series.Chunks
	return iter.Err()
}
