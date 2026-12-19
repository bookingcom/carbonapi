package promapi

import (
	"sort"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// localFloatIterator reads the immutable reader samples directly. It keeps
// the same cursor semantics as the list iterator used for wire samples.
type localFloatIterator struct {
	samples []prom.SelectSample
	index   int
}

func (it *localFloatIterator) Next() chunkenc.ValueType {
	it.index++
	if it.index >= len(it.samples) {
		return chunkenc.ValNone
	}
	return chunkenc.ValFloat
}

func (it *localFloatIterator) Seek(t chunkTimestamp) chunkenc.ValueType {
	it.index = max(it.index, 0)
	if it.index >= len(it.samples) {
		return chunkenc.ValNone
	}
	if it.samples[it.index].Timestamp >= t {
		return chunkenc.ValFloat
	}
	tail := it.samples[it.index+1:]
	it.index += 1 + sort.Search(len(tail), func(i int) bool {
		return tail[i].Timestamp >= t
	})
	if it.index >= len(it.samples) {
		return chunkenc.ValNone
	}
	return chunkenc.ValFloat
}

// SeekLatestFloat finds the last point in (lookbackStart, t]. The evaluator
// calls it on an ordered float series with ascending evaluation timestamps.
func (it *localFloatIterator) SeekLatestFloat(t, lookbackStart int64) (int64, float64, bool) {
	points := it.samples
	i := max(it.index, 0)
	if i < len(points) && points[i].Timestamp < lookbackStart {
		// Skip samples before the window after a wide step.
		it.Seek(lookbackStart)
		i = it.index
	}
	for i < len(points) && points[i].Timestamp < t {
		i++
	}
	it.index = i
	if i < len(points) && points[i].Timestamp == t {
		return t, points[i].Value, true
	}
	if i > 0 && points[i-1].Timestamp > lookbackStart {
		p := &points[i-1]
		return p.Timestamp, p.Value, true
	}
	return 0, 0, false
}

func (it *localFloatIterator) At() (int64, float64) {
	p := &it.samples[it.index]
	return p.Timestamp, p.Value
}

func (it *localFloatIterator) AtT() int64 { return it.samples[it.index].Timestamp }
func (*localFloatIterator) AtST() int64   { return 0 }
func (*localFloatIterator) Err() error    { return nil }

func (it *localFloatIterator) AtHistogram(*histogram.Histogram) (int64, *histogram.Histogram) {
	return it.AtT(), nil
}

func (it *localFloatIterator) AtFloatHistogram(*histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	return it.AtT(), nil
}
