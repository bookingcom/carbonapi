package types

import (
	"bytes"
	"math"
	"math/rand"
	"testing"
)

// spec: Encoding 1,440 Graphite JSON datapoints uses one heap allocation.
func TestPerfGraphiteJSONAllocations(t *testing.T) {
	values := make([]float64, 1440)
	for index := range values {
		values[index] = 12.5
	}
	values[720] = math.NaN()
	results := []*MetricData{
		MakeMetricData("metric.render", values[:720], 60, 1700000000),
		MakeMetricData(`metric."quoted"`, values[720:], 60, 1700000000),
	}
	var encoded []byte
	allocations := testing.AllocsPerRun(20, func() { encoded = MarshalJSON(results) })
	if allocations != 1 || !bytes.Contains(encoded, []byte(`{"target":"metric.\"quoted\"","datapoints":[[null,1700000000]`)) {
		t.Fatalf("JSON response used %g allocations for %d bytes, want one allocation and the encoded second series", allocations, len(encoded))
	}
}

func TestJSONResponse(t *testing.T) {

	tests := []struct {
		results []*MetricData
		out     []byte
	}{
		{
			[]*MetricData{
				MakeMetricData("metric1", []float64{1, 1.5, 2.25, math.NaN()}, 100, 100),
				MakeMetricData("metric2", []float64{2, 2.5, 3.25, 4, 5}, 100, 100),
			},
			[]byte(`[{"target":"metric1","datapoints":[[1,100],[1.5,200],[2.25,300],[null,400]]},{"target":"metric2","datapoints":[[2,100],[2.5,200],[3.25,300],[4,400],[5,500]]}]`),
		},
	}

	for _, tt := range tests {
		b := MarshalJSON(tt.results)
		if !bytes.Equal(b, tt.out) {
			t.Errorf("marshalJSON(%+v)=%+v, want %+v", tt.results, string(b), string(tt.out))
		}
	}
}

func TestRawResponse(t *testing.T) {

	tests := []struct {
		results []*MetricData
		out     []byte
	}{
		{
			[]*MetricData{
				MakeMetricData("metric1", []float64{1, 1.5, 2.25, math.NaN()}, 100, 100),
				MakeMetricData("metric2", []float64{2, 2.5, 3.25, 4, 5}, 100, 100),
			},
			[]byte(`metric1,100,500,100|1,1.5,2.25,None` + "\n" + `metric2,100,600,100|2,2.5,3.25,4,5` + "\n"),
		},
	}

	for _, tt := range tests {
		b := MarshalRaw(tt.results)
		if !bytes.Equal(b, tt.out) {
			t.Errorf("marshalRaw(%+v)=%+v, want %+v", tt.results, string(b), string(tt.out))
		}
	}
}

func getData(rangeSize int) []float64 {
	var data = make([]float64, rangeSize)
	var r = rand.New(rand.NewSource(99)) // nolint:gosec
	for i := range data {
		data[i] = math.Floor(1000 * r.Float64())
	}

	return data
}

func BenchmarkMarshalJSON(b *testing.B) {
	data := []*MetricData{
		MakeMetricData("metric1", getData(10000), 100, 100),
		MakeMetricData("metric2", getData(100000), 100, 100),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = MarshalJSON(data)
	}
}
