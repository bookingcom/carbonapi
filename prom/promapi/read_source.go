package promapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"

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

func (q *querier) selectStreamSeries(ctx context.Context, b backend, req promwire.SelectRequest, remainingBytes *int64, visit func(promwire.Series) error) (*sourceChunkSet, error) {
	decode := selectDecoder(req, visit)
	offer := req
	offer.AcceptSourceChunks = true
	// The legacy XOR offer suppresses sample-less metadata rows in go-carbon.
	// Ask a declining source peer for the same rows the XOR path would use.
	offer.KeepSourceSeries = false
	var accepted, readingOrdinary bool
	var source *sourceChunkSet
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
		if limit := q.limits.MaxFetchedSeries; visit != nil && limit > 0 && len(rows) > limit {
			return fetchedSeriesLimitError(limit)
		}
		source, err = sourceReadSet(ctx, rows)
		if err == nil && visit != nil {
			err = q.accountSourceRead(ctx, source)
			if err != nil {
				source = nil
			}
		}
		return err
	}, selectRangeCapabilities, 0, func(header http.Header) error {
		accepted = header.Get(prom.SelectChunksHeader) == prom.SelectSourceChunksMode
		if !accepted && visit == nil {
			return errSelectCapabilityDeclined
		}
		return chargeSelectChunkBytes(header, req.MaxChunkBytes, &left)
	})
	if err == nil {
		*remainingBytes = left
	}
	if err != nil && visit != nil && !readingOrdinary && ctx.Err() == nil && !isSourceReadLimit(err) {
		if req.MaxChunkBytes > 0 {
			err = b.selectWithChunkBytes(ctx, req, remainingBytes, visit)
		} else {
			// No rows reached the visitor. Retry the original request when an
			// old peer rejects the offer or a source response cannot be read.
			err = b.selectSeries(ctx, req, visit)
		}
	}
	return source, err
}

func isSourceReadLimit(err error) bool {
	var sampleLimit promql.ErrTooManySamples
	var seriesLimit fetchedSeriesLimitError
	var chunksLimit fetchedChunksLimitError
	var bytesLimit fetchedChunkBytesLimitError
	var gatewayLimit storeGatewayLimitError
	var limit *queryLimitError
	return errors.As(err, &sampleLimit) || errors.As(err, &seriesLimit) ||
		errors.As(err, &chunksLimit) || errors.As(err, &bytesLimit) ||
		errors.As(err, &gatewayLimit) || errors.As(err, &limit)
}

// Merge overlapping chunks from every shard before re-encoding a series.
// If an older shard declines the offer, use the bounded Select for the entire
// query so that it retains its previous sample counts and merge behavior.
func (q *querier) selectShardedStream(ctx context.Context, req promwire.SelectRequest) (*sourceChunkSet, error) {
	sets := make([]*sourceChunkSet, 0, len(q.backends))
	remainingBytes := req.MaxChunkBytes
	for _, b := range q.backends {
		set, err := q.selectStreamSeries(ctx, b, req, &remainingBytes, nil)
		if err != nil {
			if ctx.Err() == nil && isSourceReadLimit(err) {
				// Earlier rows may already exceed a frontend limit. In that case
				// bounded Select reports the earlier failure before this shard.
				if mergeSourceReadSets(sets, q.limits.MaxFetchedSeries) != nil && q.accountSourceRead(ctx, sets...) == nil {
					return nil, err
				}
			}
			return nil, ctx.Err()
		}
		if len(set.rows) != 0 {
			sets = append(sets, set)
		}
	}

	// Let the bounded path determine the existing limit error and its
	// precedence if a source read trips either budget.
	merged := mergeSourceReadSets(sets, q.limits.MaxFetchedSeries)
	if merged == nil {
		return nil, nil
	}
	if err := q.accountSourceRead(ctx, sets...); err != nil {
		return nil, ctx.Err()
	}
	return merged, nil
}

func mergeSourceReadSets(sets []*sourceChunkSet, limit int) *sourceChunkSet {
	if len(sets) == 1 {
		if limit > 0 && len(sets[0].rows) > limit {
			return nil
		}
		return sets[0]
	}
	merged := &sourceChunkSet{i: -1}
	positions := make(map[string]int)
	var key []byte
	for _, set := range sets {
		for _, row := range set.rows {
			key = row.labels.Bytes(key)
			if i, ok := positions[string(key)]; ok {
				merged.rows[i].iterables = append(merged.rows[i].iterables, row.iterables...)
				continue
			}
			if limit > 0 && len(merged.rows) >= limit {
				return nil
			}
			positions[string(key)] = len(merged.rows)
			merged.rows = append(merged.rows, row)
		}
	}
	slices.SortFunc(merged.rows, func(a, b sourceChunkSeries) int { return labels.Compare(a.labels, b.labels) })
	return merged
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
	rows       []sourceChunkSeries
	i          int
	maxSamples int
}

func (s *sourceChunkSet) Next() bool                      { s.i++; return s.i < len(s.rows) }
func (s *sourceChunkSet) At() storage.Series              { return &s.rows[s.i] }
func (*sourceChunkSet) Err() error                        { return nil }
func (*sourceChunkSet) Warnings() annotations.Annotations { return nil }

func sourceReadSet(ctx context.Context, rows []prom.SelectChunkSeries) (*sourceChunkSet, error) {
	set := &sourceChunkSet{rows: make([]sourceChunkSeries, len(rows)), i: -1}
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
			set.maxSamples += chunk.NumSamples()
		}
	}
	return set, nil
}

func (q *querier) accountSourceRead(ctx context.Context, sets ...*sourceChunkSet) error {
	// Charge in-window samples before merging across backends, just like
	// ordinary Select. Whole chunk sizes can prove a single query fits
	// without decoding it twice. A batch needs the exact remaining budget.
	remaining := *q.readSamplesLeft
	if !q.readBatch {
		upperBound := 0
		for _, set := range sets {
			upperBound += set.maxSamples
		}
		if upperBound <= remaining {
			return nil
		}
	}
	for _, set := range sets {
		for i := range set.rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			it := set.rows[i].Iterator(nil)
			for typ := it.Seek(q.mint); typ != chunkenc.ValNone && it.AtT() <= q.maxt; typ = it.Next() {
				if remaining == 0 {
					return promql.ErrTooManySamples("query execution")
				}
				remaining--
				if remaining%1024 == 0 && ctx.Err() != nil {
					return ctx.Err()
				}
			}
			if err := it.Err(); err != nil {
				return err
			}
		}
	}
	*q.readSamplesLeft = remaining
	return nil
}
