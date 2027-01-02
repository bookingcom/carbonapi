//go:build promreader

package main

import (
	"math"
	"net/http"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func TestLocalSelectRowSharesRangeSamples(t *testing.T) {
	labelSet := labels.FromStrings("__name__", "example", "id", "a")
	samples := []prom.SelectSample{
		{Timestamp: 100, Value: math.Copysign(0, -1)},
		{Timestamp: 200, Value: math.Float64frombits(0x7ff0000000000002)},
	}
	for _, rangeResult := range []bool{false, true} {
		rows := &localRows{
			ReadCloser: http.NoBody,
			ctx:        t.Context(),
			rows:       []prom.SelectSeries{{Labels: labelSet, Samples: samples}},
		}
		var source promapi.SelectRows = rows
		if rangeResult {
			source = &localRangeRows{localRows: rows}
		}
		var got promapi.SelectRow
		if err := source.ReadSelectRows(func(row promapi.SelectRow) error {
			got = row
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !labels.Equal(got.LabelSet, labelSet) || len(got.Labels) != 0 || rows.rows != nil {
			t.Fatalf("unexpected label representation or retained transport rows: %+v", got)
		}
		if !rangeResult {
			if got.RangeSamples != nil || len(got.Samples) != len(samples) {
				t.Fatalf("unexpected ordinary sample representation: %+v", got)
			}
			for i, sample := range got.Samples {
				if sample.Timestamp != samples[i].Timestamp || math.Float64bits(sample.Value) != math.Float64bits(samples[i].Value) {
					t.Fatalf("ordinary sample %d differs: %+v", i, sample)
				}
			}
			continue
		}
		if len(got.Samples) != 0 || got.RangeSamples == nil || got.RangeSamples.Len() != len(samples) {
			t.Fatalf("unexpected typed range sample representation: %+v", got)
		}
		for i := range samples {
			sample := got.RangeSamples.Get(i)
			if sample != (*localRangeSample)(&samples[i]) || sample.T() != samples[i].Timestamp ||
				math.Float64bits(sample.F()) != math.Float64bits(samples[i].Value) {
				t.Fatalf("range sample %d differs: %+v", i, sample)
			}
		}
	}
}

// spec: In-process Select exposes float samples without allocating a second sample slice.
func TestPerfLocalSelectRowSharesQueryFloats(t *testing.T) {
	samples := []prom.SelectSample{
		{Timestamp: 100, StartTimestamp: 1, Value: math.Copysign(0, -1)},
		{Timestamp: 200, Value: math.Float64frombits(0x7ff0000000000002)},
	}
	rows := &localRows{
		ReadCloser: http.NoBody,
		ctx:        t.Context(),
		rows:       []prom.SelectSeries{{Samples: samples}},
	}
	if err := rows.ReadSelectFloatRows(func(row promapi.SelectRow) error {
		if len(row.LocalFloats) != len(samples) || &row.LocalFloats[0] != &samples[0] || len(row.Samples) != 0 {
			t.Fatalf("expected the original float samples, got %+v", row)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
