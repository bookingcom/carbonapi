package promapi

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
)

// A typed SelectInProcess response already owns the chunks. The HTTP transport
// decodes the same representation after checking the acknowledgement.
type selectSourceChunksBody interface {
	SelectSourceChunks() []prom.SelectChunkSeries
}

func (q *querier) selectStreamSeries(ctx context.Context, b backend, req promwire.SelectRequest, remainingBytes *int64, visit func(promwire.Series) error) (storage.SeriesSet, error) {
	decode := selectDecoder(req, visit)
	offer := req
	offer.AcceptSourceChunks = true
	// The legacy XOR offer suppresses sample-less metadata rows in go-carbon.
	// Ask a declining source peer for the same rows the XOR path would use.
	offer.KeepSourceSeries = false
	var accepted, readingOrdinary bool
	var source storage.SeriesSet
	left := *remainingBytes
	err := b.readSelectWithCapabilities(ctx, selectPath, offer, func(body io.Reader) error {
		if !accepted {
			readingOrdinary = true
			return decode(body)
		}
		var rows []prom.SelectChunkSeries
		var err error
		if local, ok := body.(selectSourceChunksBody); ok {
			rows = local.SelectSourceChunks()
		} else if rows, err = prom.ReadSelectChunks(body); err != nil {
			return err
		}
		source, err = q.sourceReadSet(ctx, rows)
		return err
	}, selectRangeCapabilities, 0, func(header http.Header) error {
		accepted = header.Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode
		return chargeSelectChunkBytes(header, req.MaxChunkBytes, &left)
	})
	if err == nil {
		*remainingBytes = left
	}
	if err != nil && !readingOrdinary && ctx.Err() == nil {
		var sampleLimit promql.ErrTooManySamples
		var seriesLimit fetchedSeriesLimitError
		var chunksLimit fetchedChunksLimitError
		var bytesLimit fetchedChunkBytesLimitError
		var gatewayLimit storeGatewayLimitError
		switch {
		case errors.As(err, &sampleLimit), errors.As(err, &seriesLimit), errors.As(err, &chunksLimit),
			errors.As(err, &bytesLimit), errors.As(err, &gatewayLimit):
			// A recognized limit rejection applies to the ordinary request too.
		case req.MaxChunkBytes > 0:
			err = b.selectWithChunkBytes(ctx, req, remainingBytes, visit)
		default:
			// No rows reached the visitor. Retry the original request when an
			// old peer rejects the offer or a source response cannot be read.
			err = b.selectSeries(ctx, req, visit)
		}
	}
	return source, err
}

type sourceChunkSeries struct {
	labels    labels.Labels
	iterables []chunkenc.Iterable
}

func (s *sourceChunkSeries) Labels() labels.Labels { return s.labels }

func (s *sourceChunkSeries) Iterator(reuse chunkenc.Iterator) chunkenc.Iterator {
	if len(s.iterables) == 1 {
		return s.iterables[0].Iterator(reuse)
	}
	return storage.ChainSampleIteratorFromIterables(reuse, s.iterables)
}

type sourceChunkSet struct {
	rows []sourceChunkSeries
	i    int
}

func (s *sourceChunkSet) Next() bool                      { s.i++; return s.i < len(s.rows) }
func (s *sourceChunkSet) At() storage.Series              { return &s.rows[s.i] }
func (*sourceChunkSet) Err() error                        { return nil }
func (*sourceChunkSet) Warnings() annotations.Annotations { return nil }

func (q *querier) sourceReadSet(ctx context.Context, rows []prom.SelectChunkSeries) (storage.SeriesSet, error) {
	if limit := q.limits.MaxFetchedSeries; limit > 0 && len(rows) > limit {
		return nil, fetchedSeriesLimitError(limit)
	}
	set := &sourceChunkSet{rows: make([]sourceChunkSeries, len(rows)), i: -1}
	var upperBound int
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(row.Chunks) == 0 || (i > 0 && labels.Compare(rows[i-1].Labels, row.Labels) >= 0) {
			return nil, errors.New("invalid source chunk Select series")
		}
		series := &set.rows[i]
		series.labels = row.Labels
		series.iterables = make([]chunkenc.Iterable, len(row.Chunks))
		for j, raw := range row.Chunks {
			if j%1024 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			encoding := chunkenc.Encoding(raw.Type)
			headerBytes := 3
			if encoding == chunkenc.EncXOR {
				headerBytes = 2
			}
			if raw.Type < 1 || raw.Type > 255 || len(raw.Data) <= headerBytes {
				return nil, errors.New("invalid source chunk Select data")
			}
			chunk, err := chunkenc.FromData(encoding, raw.Data)
			if err != nil {
				return nil, err
			}
			series.iterables[j] = chunk
			upperBound += chunk.NumSamples()
		}
	}

	// The remote-read budget counts in-window samples. Whole chunk sizes provide a
	// cheap upper bound for a single query with budget to spare. For a batch
	// we need the exact remaining budget for the next query.
	remaining := *q.readSamplesLeft
	if !q.readBatch && upperBound <= remaining {
		return set, nil
	}
	for i := range set.rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		it := set.rows[i].Iterator(nil)
		for typ := it.Seek(q.mint); typ != chunkenc.ValNone && it.AtT() <= q.maxt; typ = it.Next() {
			if remaining == 0 {
				return nil, promql.ErrTooManySamples("query execution")
			}
			remaining--
			if remaining%1024 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
	}
	*q.readSamplesLeft = remaining
	return set, nil
}
