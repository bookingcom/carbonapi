package backend

import (
	"context"
	"time"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	"github.com/bookingcom/carbonapi/pkg/util"
	"go.uber.org/zap"
)

type renderDispatch struct {
	request types.RenderRequest
	results chan []types.Metric
	errors  chan error
}

// GroupedRenderReply preserves the original per-target replica fan-in.
type GroupedRenderReply struct {
	Metrics []types.Metric
	Stats   types.MetricRenderStats
	Errors  []error
}

// RendersGrouped publishes already routed literal reads as complete groups.
// Target order and backend membership are fixed before queue scheduling, so
// repeated queries use the same backend response-cache keys.
func RendersGrouped(ctx context.Context, choices [][]Backend, requests []types.RenderRequest,
	mismatch cfg.RenderReplicaMismatchConfig, lg *zap.Logger) []GroupedRenderReply {
	type group struct {
		backend Backend
		calls   []renderDispatch
	}
	groups := make(map[*requestQueue[*renderReq]]*group)
	fetches := make([]renderFetch, len(requests))
	finalReplicas := true
	for i, request := range requests {
		finalReplicas = finalReplicas && (len(choices[i]) == 0 || len(choices[i]) == 1 && request.FinalReplica)
		var membership []int
		fetches[i].request = request
		fetches[i].groups, membership = newRenderGroups(choices[i])
		for j, b := range choices[i] {
			g := groups[b.fastRenderQ]
			if g == nil {
				g = &group{backend: b}
				groups[b.fastRenderQ] = g
			}
			replicas := fetches[i].groups[membership[j]]
			g.calls = append(g.calls, renderDispatch{request, replicas.results, replicas.errors})
		}
	}
	renderCtx, retryCtx, cancel := renderAttemptContexts(ctx, finalReplicas)
	defer cancel()
	for _, g := range groups {
		g.backend.sendRenderGroup(renderCtx, g.calls)
	}
	// One fan-in covers every target, so the slow replica grace of each runs
	// from when its other groups answered, not after the previous target.
	collectRenderFetches(fetches, lg)
	// One backoff schedule covers every target, so a restarting store delays
	// the request once rather than once per target.
	retryUnreachable(retryCtx, fetches, lg)
	replies := make([]GroupedRenderReply, len(requests))
	for i := range fetches {
		if len(choices[i]) == 0 {
			continue
		}
		replies[i].Errors = renderGroupErrors(fetches[i].groups)
		replies[i].Metrics, replies[i].Stats = types.MergeMetrics(fetches[i].messages, mismatch, lg)
	}
	return replies
}

func (b Backend) sendRenderGroup(ctx context.Context, calls []renderDispatch) {
	queue := b.fastRenderQ
	if util.GetPriority(ctx) >= 10000 {
		queue = b.slowRenderQ
	}
	transport, supported := b.BackendImpl.(targetCoalescer)
	if !supported || !transport.SupportsTargetCoalescing() || queue.direct != nil {
		for _, call := range calls {
			b.SendRender(ctx, call.request, call.results, call.errors)
		}
		return
	}
	limit := min(b.semaSize, cap(queue.slots))
	for start := 0; start < len(calls); {
		end, bytes := start, 0
		for end < len(calls) && end-start < limit {
			r := calls[end].request
			if !literalRender(&renderReq{RenderRequest: r}) {
				break
			}
			n := encodedRenderTargetBytes(r.Targets[0])
			if end > start && (r.From != calls[start].request.From || r.Until != calls[start].request.Until || r.PathCacheFiltered != calls[start].request.PathCacheFiltered || r.Targets[0] == calls[end-1].request.Targets[0] || bytes+n > maxRenderBatchURLBytes-128) {
				break
			}
			if n > maxRenderBatchURLBytes-128 {
				break
			}
			bytes += n
			end++
		}
		if end-start < 2 {
			call := calls[start]
			b.SendRender(ctx, call.request, call.results, call.errors)
			start++
			continue
		}
		group := util.WithStableRenderBatch(ctx, end-start)
		pending := make([]*renderReq, end-start)
		for i, call := range calls[start:end] {
			pending[i] = &renderReq{RenderRequest: call.request, Ctx: group, StartTime: time.Now(), Results: call.results, Errors: call.errors}
		}
		if queue.sendMany(ctx, pending) {
			b.render.inQueue.Add(float64(len(pending)))
			b.render.enqueued.Add(float64(len(pending)))
		} else {
			for _, call := range calls[start:end] {
				call.errors <- ctx.Err()
			}
		}
		start = end
	}
}
