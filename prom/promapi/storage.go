package promapi

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"
)

type queryable struct {
	tenant             string
	sources            []string
	sourceSeriesLimits map[string]int
	backends           []backend
	splitBudget        *rangeSplitBudget
	limits             QueryLimits
	instant            bool
	mimirQueryEngine   bool
	lookbackCutoff     int64
	remoteRead         bool
	readXOR            bool
	readBatch          bool
	readSamplesLeft    *int
}

func (q queryable) Querier(mint, maxt int64) (storage.Querier, error) {
	querier := &querier{queryable: q, mint: mint, maxt: maxt}
	if len(q.sources) > 1 {
		return federatedQuerier{querier}, nil
	}
	return querier, nil
}

type querier struct {
	queryable
	mint, maxt   int64
	demands      map[*parser.VectorSelector]*selectDemand
	demandBudget *selectDemandBudget
}

func (q *querier) Select(ctx context.Context, _ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	return q.selectSeries(ctx, hints, matchers, nil, nil, nil)
}

// SelectParsed is called by the strict evaluator with the original matcher
// slice. Keep its order and repeated matchers when constructing the request.
func (q *querier) SelectParsed(ctx context.Context, hints *storage.SelectHints, alignedStart int64, selector *parser.VectorSelector) storage.SeriesSet {
	return q.selectParsedDemand(ctx, hints, &alignedStart, selector)
}

// SelectDemandParsed keeps the ordinary bounds and metadata choices of the
// parallel engine. Only the optional operation differs.
func (q *querier) SelectDemandParsed(ctx context.Context, hints *storage.SelectHints, selector *parser.VectorSelector) storage.SeriesSet {
	return q.selectParsedDemand(ctx, hints, nil, selector)
}

func (q *querier) selectParsedDemand(ctx context.Context, hints *storage.SelectHints, alignedStart *int64, selector *parser.VectorSelector) storage.SeriesSet {
	demand := q.demands[selector]
	if q.demandBudget == nil {
		return q.selectSeries(ctx, hints, selector.LabelMatchers, alignedStart, demand, nil)
	}
	var counts selectInputCounts
	set := q.selectSeries(ctx, hints, selector.LabelMatchers, alignedStart, demand, &counts)
	read := selectDemandRead{selector: selector, counts: counts}
	if counts.changed {
		read.raw = func() storage.SeriesSet {
			return q.selectSeries(ctx, hints, selector.LabelMatchers, alignedStart, nil, nil)
		}
	}
	q.demandBudget.reads = append(q.demandBudget.reads, read)
	return set
}

func (q *querier) selectSeries(ctx context.Context, hints *storage.SelectHints, matchers []*labels.Matcher, alignedStart *int64, demand *selectDemand, proof *selectInputCounts) storage.SeriesSet {
	req := promwire.SelectRequest{Tenant: q.tenant, Start: q.mint, End: q.maxt,
		KeepSourceSeries: q.remoteRead, SampleRemoteRead: q.remoteRead && !q.readXOR,
		MimirQueryEngine: q.mimirQueryEngine, AcceptXOR: q.readXOR && len(q.backends) == 1}
	// PromQL supplies the inclusive selector window, already widened for
	// lookback or range and shifted by offsets. The part start is an
	// evaluation boundary, never a lower limit on samples.
	if hints != nil {
		req.Start, req.End = hints.Start, hints.End
	}
	if q.lookbackCutoff != 0 {
		req.Start = max(req.Start, q.lookbackCutoff)
	}
	if req.Start > req.End {
		return storage.EmptySeriesSet()
	}
	status := http.StatusUnprocessableEntity
	if q.remoteRead {
		status = http.StatusBadRequest
	}
	if err := q.limits.validatePartialRange(req.Start, req.End, status); err != nil {
		return storage.ErrSeriesSet(err)
	}
	req.Matchers = wireMatchers(matchers)
	req.MaxChunkBytes = q.limits.MaxFetchedChunkBytes
	// A grouped history offer can carry the ordinary iterator on decline.
	// Treat that raw input as unproven for sibling offers, since its exact
	// sample count is known only while the strict evaluator reads it.
	historyCounterRange := demand != nil && demand.historyCounterRange
	req.AcceptHistory = q.mimirQueryEngine && len(q.backends) == 1 && !q.remoteRead &&
		q.readSamplesLeft == nil && q.splitBudget == nil && (historyCounterRange || demand == nil && proof == nil)
	if q.readXOR && len(q.backends) > 1 {
		source, err := q.selectShardedStream(ctx, req)
		if err != nil {
			return storage.ErrSeriesSet(err)
		}
		if source != nil {
			return source
		}
	}
	chunkBytesLeft := req.MaxChunkBytes
	positions := make(map[string]int)
	var all []*series
	var count int
	sampleLimit := 0
	if q.readSamplesLeft != nil {
		sampleLimit = *q.readSamplesLeft
	}
	decodeLabels := selectLabels
	if alignedStart != nil {
		decoder := selectLabelDecoder{builder: labels.NewScratchBuilder(16)}
		decodeLabels = decoder.decode
	}
	// Split validation and remote read inspect materialized samples.
	localFloats := !q.remoteRead && q.splitBudget == nil && len(q.backends) == 1
	req.BoundResponse = q.mimirQueryEngine && localFloats && !q.instant && req.MaxChunkBytes == 0 && q.backends[0].kind == "http"
	var pushed, joinPeer bool
	var original selectInputCounts
	demandSampleLimit := math.MaxInt
	if q.demandBudget != nil {
		demandSampleLimit = int(q.demandBudget.limit)
	}
	for _, b := range q.backends {
		var part int
		visit := func(in promwire.Series, sourceSeries bool) error {
			// Remote read has its own sample budget. Query evaluation accounts
			// for samples in the selected engine, after the storage fetch.
			n := len(in.Samples) + len(in.LocalFloats) + in.ChunkSamples
			if q.readSamplesLeft != nil && n > sampleLimit-count {
				return promql.ErrTooManySamples("query execution")
			}
			count += n
			if n == 0 && in.Encoded == nil && !pushed && !q.remoteRead && !sourceSeries {
				return nil
			}
			ls, err := selectRowLabels(in, decodeLabels)
			if err != nil {
				return err
			}
			if b := q.splitBudget; b != nil && n != 0 {
				for _, sample := range in.Samples {
					if sample.Histogram != nil {
						return errUnsafeRangeSplit
					}
				}
				if !b.use(n) || in.Samples[0].Timestamp < req.Start || in.Samples[len(in.Samples)-1].Timestamp > req.End {
					return errUnsafeRangeSplit
				}
				// Rate drops metadata labels. Disjoint parts must not hide
				// distinct input series that have the same output labels.
				if b.rateMetric != "" && (ls.Get(labels.MetricName) != b.rateMetric ||
					ls.Has(model.MetricTypeLabel) || ls.Has(model.MetricUnitLabel)) {
					return errUnsafeRangeSplit
				}
			}
			key := string(ls.Bytes(nil))
			if i, ok := positions[key]; ok {
				current := all[i]
				if part != 0 && part != current.part {
					current.part = part
					return current.appendSelectPart(in)
				}
				if len(current.xorChunks) != 0 || len(in.XORChunks) != 0 {
					return errors.New("duplicate series in select chunk stream")
				}
				if current.encoded != nil || in.Encoded != nil {
					return errors.New("duplicate series in encoded history Select")
				}
				current.samples = mergeSamples(materializeFloats(current.samples, current.localFloats), materializeFloats(in.Samples, in.LocalFloats))
				current.localFloats = nil
			} else {
				if limit := q.limits.MaxFetchedSeries; limit > 0 && len(all) >= limit {
					return fetchedSeriesLimitError(limit)
				}
				positions[key] = len(all)
				all = append(all, &series{labels: ls, samples: in.Samples, xorChunks: in.XORChunks, localFloats: in.LocalFloats, encoded: in.Encoded, part: part})
			}
			return nil
		}
		var declinedRange selectCapabilities
		if req.MaxChunkBytes == 0 && demand != nil && demand.rangeFunc != "" {
			rangeDemand := demand
			demand = nil
			capability := rangeCapability(rangeDemand.aggregate.Op)
			if rangeDemand.historyCounterRange || b.selectCapabilities()&capability != 0 {
				ordinary := req
				var required selectCapabilities
				if alignedStart != nil {
					ordinary, required = b.applySelectCapabilities(req, *alignedStart)
				}
				if offer, ok := rangeDemand.rangeRequest(ordinary, hints); ok {
					key := b.rangeRateInfoKey(offer.Range.Function, matchers)
					offer.Range.RateInfo = key != nil
					set, err := b.selectRange(ctx, offer, required, key, q.limits.MaxFetchedSeries, demandSampleLimit, localFloats, func(row promwire.Series) error {
						return visit(row, required&selectSourceSeries != 0)
					})
					if err == nil {
						if set != nil {
							if proof != nil {
								*proof = set.source
							}
							return set
						}
						break
					}
					if ctx.Err() != nil {
						return storage.ErrSeriesSet(ctx.Err())
					}
					if errors.Is(err, errSelectDemandLimit) {
						if req.AcceptHistory {
							proof = nil
						}
						return q.selectSeries(ctx, hints, matchers, alignedStart, nil, proof)
					}
					declinedRange = capability
					if errors.Is(err, errInvalidRangeRateInfo) {
						declinedRange = selectRangeRateInfo
					}
					if !errors.Is(err, errSelectCapabilityDeclined) && !errors.Is(err, errSelectDecodedBudget) {
						b.capabilities.And(^uint32(declinedRange))
					}
					// Discard any ordinary rows decoded before a bad frame.
					clear(positions)
					all, count = nil, 0
				}
			}
		}

		var err error
		offered, enhanced := demand.request(req)
		switch {
		case req.AcceptXOR:
			var source *sourceChunkSet
			source, err = q.selectStreamSeries(ctx, b, req, &chunkBytesLeft, func(in promwire.Series) error { return visit(in, false) })
			if source != nil {
				return source
			}
		case req.MaxChunkBytes > 0:
			req.KeepSourceSeries = req.KeepSourceSeries || alignedStart != nil
			err = b.selectWithChunkBytes(ctx, req, &chunkBytesLeft, func(row promwire.Series) error {
				return visit(row, req.KeepSourceSeries)
			})
		case enhanced:
			joinPeer, original, err = b.selectPlanned(ctx, offered, alignedStart, demandSampleLimit, q.limits.MaxFetchedSeries, proof != nil, &pushed, visit)
			if err != nil && ctx.Err() == nil {
				// Enhanced reads have private state. Retry from the original
				// bounds and matcher order before exposing any rows or error.
				return q.selectSeries(ctx, hints, matchers, alignedStart, nil, proof)
			}
		case alignedStart == nil:
			decode := selectQueryDecoder(req, func(in promwire.Series) error { return visit(in, false) }, localFloats)
			err = b.readSelectWithCapabilities(ctx, selectPath, req, decode, selectRangeCapabilities, 0, nil)
		default:
			req.KeepSourceSeries = q.instant
			// A declined range offer restores the original bounds. The
			// ordinary strict HTTP read can still negotiate XOR.
			req.AcceptXOR = q.mimirQueryEngine && localFloats && b.kind == "http"
			err = b.selectWithDemand(ctx, req, *alignedStart, declinedRange, func(row promwire.Series, keepSourceSeries bool, partition int) error {
				part = partition
				return visit(row, keepSourceSeries)
			}, localFloats)
		}
		if errors.Is(err, errSelectDecodedBudget) {
			err = errBackendOversize
		}
		if err != nil {
			var tooMany promql.ErrTooManySamples
			var status *selectHTTPError
			var fetched fetchedSeriesLimitError
			var gateway storeGatewayLimitError
			var limit *queryLimitError
			var chunkBytes fetchedChunkBytesLimitError
			var chunks fetchedChunksLimitError
			switch {
			case errors.As(err, &gateway):
				return storage.ErrSeriesSet(gateway)
			case errors.As(err, &limit):
				return storage.ErrSeriesSet(limit)
			case errors.As(err, &chunkBytes):
				return storage.ErrSeriesSet(chunkBytes)
			case errors.As(err, &chunks):
				return storage.ErrSeriesSet(chunks)
			case errors.As(err, &fetched):
				return storage.ErrSeriesSet(fetched)
			case errors.As(err, &status) && status.code == http.StatusGatewayTimeout &&
				status.message == backendQueryTimeout:
				return storage.ErrSeriesSet(status)
			case errors.Is(err, errUnsafeRangeSplit), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.As(err, &tooMany):
				return storage.ErrSeriesSet(err)
			default:
				return storage.ErrSeriesSet(promql.ErrStorage{Err: err})
			}
		}
	}
	if q.readSamplesLeft != nil {
		*q.readSamplesLeft -= count
	}
	if joinPeer {
		demand.join.recordPeer(all)
	}
	if proof != nil {
		switch {
		case pushed:
			*proof = original
		case original.changed:
			*proof = selectInputCounts{series: len(all), samples: original.samples, proven: original.samples >= count, changed: true}
		default:
			*proof = selectInputCounts{series: len(all), samples: count, proven: !slices.ContainsFunc(all, func(row *series) bool {
				return row.encoded != nil || !row.FloatOnly()
			})}
		}
	}
	if pushed {
		return pushedAggregateSet{SeriesSet: &seriesSet{series: all}}
	}
	// Individual shards are ordered, but their concatenation need not be.
	slices.SortFunc(all, func(a, b *series) int { return labels.Compare(a.labels, b.labels) })
	return &seriesSet{series: all}
}

func wireMatchers(matchers []*labels.Matcher) []promwire.Matcher {
	var out []promwire.Matcher
	for _, m := range matchers {
		out = append(out, promwire.Matcher{Name: m.Name, Value: m.Value, Type: m.Type.String()})
	}
	return out
}

// Configured backend order resolves samples with the same labels and timestamp.
// A sample unique to one backend is retained, including stale NaN markers.
func mergeSamples(a, b []promwire.Sample) []promwire.Sample {
	out := make([]promwire.Sample, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		switch {
		case a[0].Timestamp < b[0].Timestamp:
			out, a = append(out, a[0]), a[1:]
		case a[0].Timestamp > b[0].Timestamp:
			out, b = append(out, b[0]), b[1:]
		default:
			out, a, b = append(out, a[0]), a[1:], b[1:]
		}
	}
	return append(append(out, a...), b...)
}

// Duplicate labels use the existing timestamp merge. Owned float rows
// normally arrive once per label set from the in-process reader.
func materializeFloats(samples []promwire.Sample, floats []prom.SelectSample) []promwire.Sample {
	if len(floats) == 0 {
		return samples
	}
	out := make([]promwire.Sample, len(floats))
	for i, sample := range floats {
		out[i] = promwire.Sample{Timestamp: sample.Timestamp, Value: sample.Value}
	}
	return out
}

var errLabelQuery = errors.New("label queries are unavailable on the instant query backend")

func (*querier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, errLabelQuery
}

func (*querier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, errLabelQuery
}

func (*querier) Close() error { return nil }

type seriesSet struct {
	series []*series
	i      int
}

func (s *seriesSet) Next() bool {
	if s.i == len(s.series) {
		return false
	}
	s.i++
	return true
}

func (s *seriesSet) At() storage.Series              { return s.series[s.i-1] }
func (*seriesSet) Err() error                        { return nil }
func (*seriesSet) Warnings() annotations.Annotations { return nil }

type series struct {
	labels      labels.Labels
	samples     []promwire.Sample
	xorChunks   []byte
	localFloats []prom.SelectSample
	encoded     storage.Series
	part        int
}

// Raw Select partitions are disjoint and ordered by time. Preserve compressed
// bytes when both parts can use XOR, including across chunk boundaries.
func (s *series) appendSelectPart(in promwire.Series) error {
	if len(s.samples)+len(in.Samples) == 0 {
		s.xorChunks = append(s.xorChunks, in.XORChunks...)
		return nil
	}
	if len(s.xorChunks) != 0 {
		var err error
		s.samples, err = appendSelectXOR(nil, s.xorChunks)
		if err != nil {
			return err
		}
		s.xorChunks = nil
	}
	s.samples = append(s.samples, in.Samples...)
	if len(in.XORChunks) == 0 {
		return nil
	}
	var err error
	s.samples, err = appendSelectXOR(s.samples, in.XORChunks)
	return err
}

func appendSelectXOR(out []promwire.Sample, data []byte) ([]promwire.Sample, error) {
	var iter xorIterator
	iter.reset(data)
	for iter.Next() != chunkenc.ValNone {
		timestamp, value := iter.At()
		out = append(out, promwire.Sample{Timestamp: timestamp, Value: value})
	}
	return out, iter.Err()
}

func (s *series) Labels() labels.Labels { return s.labels }

// Each evaluator owns its iterator over the immutable selected samples.
func (*series) ConcurrentIterators() bool { return true }

// FloatOnly reports whether the range evaluator can use a float accumulator.
// The chunk encoding accepted here carries floats only.
func (s *series) FloatOnly() bool {
	if s.encoded != nil {
		floats, ok := s.encoded.(interface{ FloatOnly() bool })
		return ok && floats.FloatOnly()
	}
	for _, sample := range s.samples {
		if sample.Histogram != nil {
			return false
		}
	}
	return true
}

// OrderedFloats permits a forward-only range cursor over ordered float samples.
// XOR chunks stay on the buffered path, which already handles chunk boundaries.
func (s *series) OrderedFloats() bool {
	if s.encoded != nil {
		return s.FloatOnly()
	}
	if len(s.xorChunks) != 0 || len(s.samples)+len(s.localFloats) == 0 {
		return false
	}
	if len(s.localFloats) != 0 {
		for i := 1; i < len(s.localFloats); i++ {
			if s.localFloats[i].Timestamp <= s.localFloats[i-1].Timestamp {
				return false
			}
		}
		return true
	}
	for i, sample := range s.samples {
		if sample.Histogram != nil || i > 0 && sample.Timestamp <= s.samples[i-1].Timestamp {
			return false
		}
	}
	return true
}

// Ordinary CarbonAPI Select has always omitted the TSDB start timestamp.
type historyIterator struct{ chunkenc.Iterator }

func (*historyIterator) AtST() int64 { return 0 }

func (s *series) Iterator(reuse chunkenc.Iterator) chunkenc.Iterator {
	if s.encoded != nil {
		it, ok := reuse.(*historyIterator)
		if !ok {
			it = &historyIterator{}
		}
		it.Iterator = s.encoded.Iterator(it.Iterator)
		return it
	}
	if len(s.xorChunks) != 0 {
		it, ok := reuse.(*xorIterator)
		if !ok {
			it = &xorIterator{}
		}
		it.reset(s.xorChunks)
		return it
	}
	if len(s.localFloats) != 0 {
		it, ok := reuse.(*localFloatIterator)
		if !ok {
			it = &localFloatIterator{}
		}
		it.samples, it.index = s.localFloats, -1
		return it
	}
	samples := selectSamples(s.samples)
	if it, ok := reuse.(interface{ Reset(storage.Samples) }); ok {
		it.Reset(samples)
		return reuse
	}
	return storage.NewListSeriesIterator(samples)
}

type selectSamples []promwire.Sample

func (s selectSamples) Len() int                { return len(s) }
func (s selectSamples) Get(i int) chunks.Sample { return (*selectSample)(&s[i]) }

type selectSample promwire.Sample

func (p *selectSample) T() int64   { return p.Timestamp }
func (*selectSample) ST() int64    { return 0 }
func (p *selectSample) F() float64 { return p.Value }
func (p *selectSample) H() *histogram.Histogram {
	if p.Histogram == nil || p.Histogram.IsFloatHistogram() {
		return nil
	}
	h := p.Histogram.ToIntHistogram()
	h.PositiveBuckets = slices.Clone(h.PositiveBuckets)
	h.NegativeBuckets = slices.Clone(h.NegativeBuckets)
	return h
}

func (p *selectSample) FH() *histogram.FloatHistogram {
	if p.Histogram == nil {
		return nil
	}
	h := p.Histogram.ToFloatHistogram()
	if p.Histogram.IsFloatHistogram() {
		h.PositiveBuckets = slices.Clone(h.PositiveBuckets)
		h.NegativeBuckets = slices.Clone(h.NegativeBuckets)
	}
	return h
}

func (p *selectSample) Type() chunkenc.ValueType {
	if p.Histogram == nil {
		return chunkenc.ValFloat
	}
	if p.Histogram.IsFloatHistogram() {
		return chunkenc.ValFloatHistogram
	}
	return chunkenc.ValHistogram
}

func (p *selectSample) Copy() chunks.Sample {
	cloned := *p
	return &cloned
}
