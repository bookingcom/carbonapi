package promapi

import (
	"math"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi/internal/promwire"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestLocalFloatIteratorMatchesListIterator(t *testing.T) {
	points := []prom.SelectSample{
		{Timestamp: -100, Value: math.Copysign(0, -1), StartTimestamp: -200},
		{Timestamp: 0, Value: math.Float64frombits(0x7ff0000000000002)},
		{Timestamp: 400, Value: 23},
	}
	raw := &series{samples: materializeFloats(nil, points)}
	local := &series{localFloats: points}
	check := func(want, got chunkenc.Iterator) {
		t.Helper()
		for _, ts := range []int64{-101, -100, -1, 0, -3, 10, 400, 401, 0} {
			state := want.Seek(ts)
			if actual := got.Seek(ts); actual != state {
				t.Fatalf("seek %d = %s, expected %s", ts, actual, state)
			}
			if state == chunkenc.ValNone {
				continue
			}
			wantT, wantV := want.At()
			gotT, gotV := got.At()
			if gotT != wantT || got.AtT() != want.AtT() || got.AtST() != want.AtST() ||
				math.Float64bits(gotV) != math.Float64bits(wantV) {
				t.Fatalf("seek %d: got (%d, %x), expected (%d, %x)", ts, gotT, math.Float64bits(gotV), wantT, math.Float64bits(wantV))
			}
		}
	}
	got := local.Iterator(nil)
	want := raw.Iterator(nil)
	check(want, got)
	check(raw.Iterator(want), local.Iterator(got))

	// A repeated label set keeps the earlier value at the same timestamp.
	merged := mergeSamples(materializeFloats(nil, points),
		[]promwire.Sample{{Timestamp: 0, Value: 8}, {Timestamp: 1, Value: 9}})
	if len(merged) != 4 || math.Float64bits(merged[1].Value) != math.Float64bits(points[1].Value) ||
		merged[2].Timestamp != 1 || merged[2].Value != 9 {
		t.Fatalf("mixed representation merge: %+v", merged)
	}
}
