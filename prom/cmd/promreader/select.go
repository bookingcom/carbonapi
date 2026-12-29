package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

type localSelectTransport struct {
	selectRows          func(http.ResponseWriter, *http.Request) (*prom.SelectResponse, *prom.LimitError)
	wire                http.RoundTripper
	historyCounterRange func(string) bool
}

func (t localSelectTransport) SupportsInProcessHistoryCounterRange(tenant string) bool {
	return t.historyCounterRange != nil && t.historyCounterRange(tenant)
}

func (t localSelectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	discovery := req.URL.Path == "/prom/v1/labels" || req.URL.Path == "/prom/v1/label_values"
	if req.Method != http.MethodPost || (!discovery && req.URL.Path != prom.SelectPath) ||
		req.GetBody == nil || req.Header.Get("Accept-Encoding") != "" {
		return t.wire.RoundTrip(req)
	}
	defer req.Body.Close()
	r := req.Clone(req.Context())
	r.RequestURI = req.URL.RequestURI()
	r.RemoteAddr = "127.0.0.1:0"
	w := &selectResponseWriter{header: make(http.Header), discovery: discovery}
	result, limit := t.selectRows(w, r)
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if w.status != http.StatusOK {
		body := io.NopCloser(&w.body)
		if w.historyErr != nil {
			body = localSelectHistoryError{ReadCloser: body, cause: w.historyErr}
		} else if limit != nil {
			body = localSelectLimit{ReadCloser: body, limit: limit}
		}
		return &http.Response{StatusCode: w.status, Header: w.header, Body: body}, nil
	}
	if discovery {
		return &http.Response{StatusCode: w.status, Header: w.header, Body: io.NopCloser(&w.body)}, nil
	}
	if result == nil || !canReadLocalRows(r, result) {
		retry := req.Clone(req.Context())
		body, err := req.GetBody()
		if err != nil {
			return nil, err
		}
		retry.Body = body
		return t.wire.RoundTrip(retry)
	}
	if result.ChunkSeries != nil {
		body := localSourceChunks{ReadCloser: http.NoBody, rows: result.ChunkSeries}
		return &http.Response{StatusCode: w.status, Header: w.header, Body: body}, nil
	}
	rows := &localRows{ReadCloser: http.NoBody, ctx: req.Context(), rows: result.Series}
	var body io.ReadCloser = rows
	if result.Range != nil {
		body = &localRangeRows{localRows: rows, result: result.Range}
	}
	return &http.Response{StatusCode: w.status, Header: w.header, Body: body}, nil
}

// The composite only mounts sealed data, so its typed Select rejection
// carries store-side provenance across the in-process HTTP transport.
type localSelectLimit struct {
	io.ReadCloser
	limit *prom.LimitError
}

func (r localSelectLimit) SelectLimit() (string, int64) {
	return r.limit.Reason, r.limit.Limit
}

// The optional writer callback keeps the history error in the local transport.
type localSelectHistoryError struct {
	io.ReadCloser
	cause error
}

func (r localSelectHistoryError) SelectHistoryError() error { return r.cause }

func canReadLocalRows(r *http.Request, result *prom.SelectResponse) bool {
	histograms := r.Header.Get(prom.SelectHistogramsHeader) == "1"
	for _, row := range result.Series {
		if row.Packed != nil {
			return false
		}
		if !histograms {
			for _, sample := range row.Samples {
				if sample.Histogram != nil {
					return false
				}
			}
		}
	}
	return true
}

// Keep diagnostics within the frontend's error-read budget. A successful wire
// response is streamed by the loopback transport when the typed path declines.
type selectResponseWriter struct {
	header     http.Header
	status     int
	body       bytes.Buffer
	discovery  bool
	historyErr error
}

func (w *selectResponseWriter) SetSelectHistoryError(err error) { w.historyErr = err }

func (w *selectResponseWriter) Header() http.Header { return w.header }

func (w *selectResponseWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *selectResponseWriter) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	if w.status != http.StatusOK {
		_, _ = w.body.Write(p[:min(len(p), 4097-w.body.Len())])
	} else if w.discovery {
		return w.body.Write(p)
	}
	return len(p), nil
}

type localRangeRows struct {
	*localRows
	result *prom.RangeResult
}

func (r *localRangeRows) SelectRangeMetadata() promapi.SelectRangeMetadata {
	return promapi.SelectRangeMetadata{
		SourceSeries:  r.result.Series,
		SourceSamples: r.result.Samples,
		RateInfoNames: r.result.RateInfoNames,
	}
}

func (r *localRangeRows) ReadSelectRows(visit func(promapi.SelectRow) error) error {
	return r.readSelectRows(visit, true, false)
}

type localRows struct {
	io.ReadCloser
	ctx  context.Context
	rows []prom.SelectSeries
}

func (r *localRows) ReadSelectRows(visit func(promapi.SelectRow) error) error {
	return r.readSelectRows(visit, false, false)
}

func (r *localRows) ReadSelectFloatRows(visit func(promapi.SelectRow) error) error {
	return r.readSelectRows(visit, false, true)
}

func (r *localRows) readSelectRows(visit func(promapi.SelectRow) error, rangeResult, localFloats bool) error {
	rows := r.rows
	r.rows = nil
	for i, row := range rows {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		rows[i] = prom.SelectSeries{}
		out := promapi.SelectRow{
			LabelSet:   row.Labels,
			RangeOrder: row.RangeOrder,
			XORChunks:  row.XORChunks,
			Encoded:    row.Encoded,
		}
		if len(row.XORChunks) != 0 {
			count, err := promapi.SelectChunkSamples(row.XORChunks)
			if err != nil {
				return err
			}
			out.ChunkSamples = count
		}
		if rangeResult && len(row.Samples) != 0 {
			out.RangeSamples = localRangeSamples(row.Samples)
		} else if localFloats && len(row.Samples) != 0 && !slices.ContainsFunc(row.Samples, hasHistogram) {
			out.LocalFloats = row.Samples
		} else if len(row.Samples) > 0 {
			out.Samples = make([]promapi.SelectSample, len(row.Samples))
			for j, sample := range row.Samples {
				p := &out.Samples[j]
				p.Timestamp, p.Value = sample.Timestamp, sample.Value
				if h := sample.Histogram; h != nil {
					if h.Float != nil {
						histogram := prompb.FromFloatHistogram(sample.Timestamp, h.Float)
						p.Histogram = &histogram
					} else {
						histogram := prompb.FromIntHistogram(sample.Timestamp, h.Int)
						p.Histogram = &histogram
					}
				}
			}
		}
		if err := visit(out); err != nil {
			return err
		}
	}
	return nil
}

func hasHistogram(s prom.SelectSample) bool { return s.Histogram != nil }

type localSourceChunks struct {
	io.ReadCloser
	rows []prom.SelectChunkSeries
}

func (r localSourceChunks) SelectSourceChunks() []prom.SelectChunkSeries { return r.rows }

// Each result owns its immutable samples. The frontend keeps the slice after the
// transport releases the row, and each evaluator creates its own iterator.
type localRangeSamples []prom.SelectSample

func (s localRangeSamples) Len() int { return len(s) }
func (s localRangeSamples) Get(i int) chunks.Sample {
	return (*localRangeSample)(&s[i])
}

type localRangeSample prom.SelectSample

func (s *localRangeSample) T() int64   { return s.Timestamp }
func (*localRangeSample) ST() int64    { return 0 }
func (s *localRangeSample) F() float64 { return s.Value }
func (s *localRangeSample) H() *histogram.Histogram {
	if h := s.Histogram; h != nil {
		return h.Int
	}
	return nil
}
func (s *localRangeSample) FH() *histogram.FloatHistogram {
	if h := s.Histogram; h != nil {
		return h.Float
	}
	return nil
}
func (s *localRangeSample) Type() chunkenc.ValueType {
	if s.Histogram == nil {
		return chunkenc.ValFloat
	}
	if s.Histogram.Float != nil {
		return chunkenc.ValFloatHistogram
	}
	return chunkenc.ValHistogram
}
func (s *localRangeSample) Copy() chunks.Sample {
	clone := *s
	if s.Histogram != nil {
		h := *s.Histogram
		if h.Int != nil {
			h.Int = h.Int.Copy()
		}
		if h.Float != nil {
			h.Float = h.Float.Copy()
		}
		clone.Histogram = &h
	}
	return &clone
}
