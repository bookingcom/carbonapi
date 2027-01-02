package expr

import (
	"context"
	"math"
	"testing"

	"github.com/bookingcom/carbonapi/pkg/expr/interfaces"
	"github.com/bookingcom/carbonapi/pkg/expr/metadata"
	"github.com/bookingcom/carbonapi/pkg/expr/types"
	"github.com/bookingcom/carbonapi/pkg/parser"
)

type perfObservedTransform struct {
	interfaces.Function
	result *types.MetricData
}

func (transform *perfObservedTransform) OwnsPointStorage() bool {
	owner, ok := transform.Function.(interfaces.PointStorageOwner)
	return ok && owner.OwnsPointStorage()
}

func (transform *perfObservedTransform) Do(ctx context.Context, expression parser.Expr, from, until int32,
	values map[parser.MetricRequest][]*types.MetricData, getTargetData interfaces.GetTargetData) ([]*types.MetricData, error) {
	result, err := transform.Function.Do(ctx, expression, from, until, values, getTargetData)
	if len(result) == 1 {
		transform.result = result[0]
	}
	return result, err
}

// spec: A Graphite offset over an owned series reuses both point buffers, while an offset over a shared series reuses neither.
func TestPerfOwnedExpressionPointBuffers(t *testing.T) {
	const childName = "perfObservedScale"
	metadata.FunctionMD.Lock()
	child := &perfObservedTransform{Function: metadata.FunctionMD.Functions["scale"]}
	metadata.FunctionMD.Functions[childName] = child
	metadata.FunctionMD.Unlock()
	t.Cleanup(func() {
		metadata.FunctionMD.Lock()
		delete(metadata.FunctionMD.Functions, childName)
		metadata.FunctionMD.Unlock()
	})
	input := types.MakeMetricData("metric", []float64{4, math.NaN()}, 1, 10)
	values := map[parser.MetricRequest][]*types.MetricData{{Metric: "metric", From: 10, Until: 12}: {input}}
	evaluate := func(target string, want float64) *types.MetricData {
		t.Helper()
		expression, _, err := parser.ParseExpr(target)
		if err != nil {
			t.Fatal(err)
		}
		result, err := EvalExpr(t.Context(), expression, 10, 12, values, nil)
		if err != nil || len(result) != 1 || result[0].Values[0] != want || !result[0].IsAbsent[1] {
			t.Fatalf("%s: result = %v, error = %v, want value %g followed by a missing point", target, result, err, want)
		}
		return result[0]
	}
	owned := evaluate("offset("+childName+"(metric,2),3)", 11)
	if child.result == nil || &owned.Values[0] != &child.result.Values[0] || &owned.IsAbsent[0] != &child.result.IsAbsent[0] {
		t.Fatal("offset did not reuse the owned scale point buffers")
	}
	shared := evaluate("offset(metric,3)", 7)
	if &shared.Values[0] == &input.Values[0] || &shared.IsAbsent[0] == &input.IsAbsent[0] || input.Values[0] != 4 || !input.IsAbsent[1] {
		t.Fatal("evaluation reused or modified a shared point buffer")
	}
}
