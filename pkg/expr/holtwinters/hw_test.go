package holtwinters

import (
	"math"
	"testing"
)

func TestHoltWintersAnalysisCoarseSteps(t *testing.T) {
	// A step of a day or more used to index the seasonal of the point being
	// computed and panic with index out of range.
	for _, step := range []int32{86400, 2 * 86400, 0} {
		predictions, deviations := HoltWintersAnalysis([]float64{5, 5, 5, 5}, step)
		for i := range predictions {
			if predictions[i] != 5 || deviations[i] != 0 {
				t.Errorf("step %d: point %d predicted %v with deviation %v, want 5 and 0 for a constant series", step, i, predictions[i], deviations[i])
			}
		}
		series := []float64{5, math.NaN(), 7, 6}
		predictions, deviations = HoltWintersAnalysis(series, step)
		if len(predictions) != len(series) || len(deviations) != len(series) {
			t.Fatalf("step %d: got %d predictions and %d deviations for %d points", step, len(predictions), len(deviations), len(series))
		}
	}
}

func TestHoltWintersAnalysisHourlyUnchanged(t *testing.T) {
	// Values recorded before the coarse-step fix: a 24-point season must
	// produce the same forecast as before. The tolerance covers fused
	// multiply-add on arm64.
	series := make([]float64, 3*24)
	for i := range series {
		series[i] = 100 + 10*math.Sin(float64(i)*2*math.Pi/24) + float64(i%5)
	}
	series[30] = math.NaN()
	predictions, deviations := HoltWintersAnalysis(series, 3600)
	for _, c := range []struct {
		i                     int
		prediction, deviation float64
	}{
		{1, 100, 0.3588190451025213},
		{24, 98.53475371087596, 0.5465246289124039},
		{25, 99.40028931344844, 0.6417272543499465},
		{30, 103.60648266294247, 0},
		{31, math.NaN(), 11.715337817900702},
		{32, 111.17703899998499, 0.6346277266665782},
		{48, 100.02954283580651, 0.7889178824405126},
		{71, 99.07928284912008, 0.270240986124836},
	} {
		p := predictions[c.i]
		if !(near(p, c.prediction) || math.IsNaN(p) && math.IsNaN(c.prediction)) || !near(deviations[c.i], c.deviation) {
			t.Errorf("point %d: got prediction %v deviation %v, want %v %v", c.i, p, deviations[c.i], c.prediction, c.deviation)
		}
	}
}

func near(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b))
}
