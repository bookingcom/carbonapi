package backend

import (
	"context"
	"testing"
	"time"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	"go.uber.org/zap"
)

func TestRenderStallingReplica(t *testing.T) {
	// The production grace is enabled, but a path-cache selection containing
	// only one DC has no cross-DC coverage and cannot arm that grace timer.
	slowGrace(t, time.Second)
	for _, grouped := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "grouped"}[grouped], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			slow := coalesceBackend(func(ctx context.Context, r types.RenderRequest) ([]types.Metric, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}, 4)
			fast := coalesceBackend(func(ctx context.Context, r types.RenderRequest) ([]types.Metric, error) {
				return coalesceMetrics(r.Targets), nil
			}, 4)
			slow.Proc()
			fast.Proc()
			bs := []Backend{slow, fast}
			req := types.NewRenderRequest([]string{"data"}, 1, 4)
			start := time.Now()
			var metrics []types.Metric
			if grouped {
				metrics = RendersGrouped(ctx, [][]Backend{bs}, []types.RenderRequest{req}, cfg.RenderReplicaMismatchConfig{}, zap.NewNop())[0].Metrics
			} else {
				metrics, _, _ = Renders(ctx, bs, req, cfg.RenderReplicaMismatchConfig{}, zap.NewNop())
			}
			if ctx.Err() != nil || time.Since(start) > 250*time.Millisecond {
				t.Fatalf("healthy replica held until caller deadline: %s, %v", time.Since(start), ctx.Err())
			}
			if len(metrics) != 1 || metrics[0].Values[1] != 42 {
				t.Fatalf("lost healthy replica data: %+v", metrics)
			}
		})
	}
}

func TestRenderStallingBackendDoesNotInventData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	slow := coalesceBackend(func(ctx context.Context, r types.RenderRequest) ([]types.Metric, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}, 1)
	slow.Proc()
	metrics, _, errs := Renders(ctx, []Backend{slow}, types.NewRenderRequest([]string{"data"}, 1, 4), cfg.RenderReplicaMismatchConfig{}, zap.NewNop())
	if len(metrics) != 0 || len(errs) != 1 || ctx.Err() != nil {
		t.Fatalf("unanswered fetch = %v, %v; caller=%v", metrics, errs, ctx.Err())
	}
}
