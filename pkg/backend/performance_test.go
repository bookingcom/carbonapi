package backend

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	"github.com/bookingcom/carbonapi/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

// spec: A Graphite Find or Info across three backends dispatches all three requests before waiting for any reply.
func TestPerfLookupBackendFanOut(t *testing.T) {
	t.Run("find", func(t *testing.T) {
		perfCheckBackendFanOut(t, func(backend Backend) *requestQueue[*findReq] { return backend.findQ },
			func(ctx context.Context, backends []Backend) []error {
				_, errs := Finds(ctx, backends, types.NewFindRequest("metric.*"), nil)
				return errs
			}, func(req *findReq) { req.Results <- types.Matches{} })
	})
	t.Run("info", func(t *testing.T) {
		perfCheckBackendFanOut(t, func(backend Backend) *requestQueue[*infoReq] { return backend.infoQ },
			func(ctx context.Context, backends []Backend) []error {
				_, errs := Infos(ctx, backends, types.NewInfoRequest("metric.first"))
				return errs
			}, func(req *infoReq) { req.Results <- nil })
	})
}

// spec: A Graphite render across three backends dispatches all three requests before waiting for any reply.
func TestPerfRenderBackendFanOut(t *testing.T) {
	perfCheckBackendFanOut(t, func(backend Backend) *requestQueue[*renderReq] { return backend.fastRenderQ },
		func(ctx context.Context, backends []Backend) []error {
			request := types.NewRenderRequest([]string{"metric.first"}, 1, 4)
			_, _, errs := Renders(ctx, backends, request, cfg.RenderReplicaMismatchConfig{}, zap.NewNop())
			return errs
		}, func(req *renderReq) { req.Results <- coalesceMetrics(req.Targets) })
}

func perfCheckBackendFanOut[Request any](t *testing.T, queue func(Backend) *requestQueue[Request],
	dispatch func(context.Context, []Backend) []error, reply func(Request)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		backends := make([]Backend, 3)
		for index := range backends {
			backends[index] = coalesceBackend(nil, 1)
		}
		done := make(chan []error, 1)
		go func() { done <- dispatch(t.Context(), backends) }()
		firstBatch := 0
		seen := make([]int, len(backends))
		for round := range backends {
			synctest.Wait()
			var pending []Request
			for index, backend := range backends {
				for req, ok := queue(backend).tryRecv(); ok; req, ok = queue(backend).tryRecv() {
					seen[index]++
					pending = append(pending, req)
				}
			}
			if round == 0 {
				firstBatch = len(pending)
			}
			for _, req := range pending {
				reply(req)
			}
		}
		if errs := <-done; len(errs) != 0 || firstBatch != 3 || !slices.Equal(seen, []int{1, 1, 1}) {
			t.Fatalf("dispatched %d before the first reply, total by backend = %v, errors = %v; want 3, [1 1 1], no errors", firstBatch, seen, errs)
		}
	})
}

// spec: With renders of priority 9,999 and 10,000 queued, the backend takes the smaller render first.
func TestPerfBackendRenderPriority(t *testing.T) {
	backend := coalesceBackend(nil, 1)
	results, errs := make(chan []types.Metric, 2), make(chan error, 2)
	backend.SendRender(util.WithPriority(t.Context(), 10_000), types.NewRenderRequest([]string{"large"}, 1, 4), results, errs)
	backend.SendRender(util.WithPriority(t.Context(), 9_999), types.NewRenderRequest([]string{"small"}, 1, 4), results, errs)
	if got := backend.nextRender().Targets[0]; got != "small" {
		t.Fatalf("first render = %q, want small", got)
	}
	if got := backend.nextRender().Targets[0]; got != "large" {
		t.Fatalf("second render = %q, want large", got)
	}
}

type perfDurationVector struct {
	prometheus.ObserverVec
	lookups      int
	observations int
}

func (vector *perfDurationVector) WithLabelValues(...string) prometheus.Observer {
	vector.lookups++
	return prometheus.ObserverFunc(func(float64) { vector.observations++ })
}

// spec: Two Graphite renders on one backend share one resolved duration observer.
func TestPerfBackendDurationObserverReuse(t *testing.T) {
	vector := &perfDurationVector{}
	backend := coalesceBackend(func(_ context.Context, req types.RenderRequest) ([]types.Metric, error) {
		return coalesceMetrics(req.Targets), nil
	}, 1)
	backend.backendDuration = vector
	backend.render = newRequestMetrics(backend.backendState, "render")
	for range 2 {
		req := coalesceRequest(t.Context(), "metric.first")
		backend.renderOne(req)
		if len(req.Results) != 1 {
			t.Fatal("backend did not return the render result")
		}
	}
	if vector.lookups != 1 || vector.observations != 2 {
		t.Fatalf("duration observer lookups = %d, observations = %d; want 1 and 2", vector.lookups, vector.observations)
	}
}

// spec: Two Graphite results from one backend share one source cluster slice.
func TestPerfBackendSourceClusterReuse(t *testing.T) {
	backend := coalesceBackend(func(_ context.Context, req types.RenderRequest) ([]types.Metric, error) {
		return coalesceMetrics(req.Targets), nil
	}, 1)
	first := coalesceRequest(t.Context(), "metric.first")
	second := coalesceRequest(t.Context(), "metric.second")
	backend.renderOne(first)
	backend.renderOne(second)
	firstResult := <-first.Results
	secondResult := <-second.Results
	firstClusters, secondClusters := firstResult[0].SourceClusters, secondResult[0].SourceClusters
	if !slices.Equal(firstClusters, []string{"fixture"}) || !slices.Equal(secondClusters, firstClusters) || &firstClusters[0] != &secondClusters[0] {
		t.Fatalf("source cluster slices %v and %v do not share the same backing array", firstClusters, secondClusters)
	}
}
