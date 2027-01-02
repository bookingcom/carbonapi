package carbonapi

import (
	"context"
	"iter"
	"slices"

	"github.com/bookingcom/carbonapi/pkg/backend"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	"go.uber.org/zap"
)

func finalRenderAttempt(all, selected []backend.Backend) bool {
	if len(selected) > 1 {
		for _, b := range selected {
			_, cluster, _ := b.BackendInfo()
			if cluster == "" {
				// Ungrouped stores have no replica coverage for the slow
				// replica grace. Keep the cap on these multi-store routes.
				return false
			}
		}
	}
	for range omittedRenderReplicas(all, selected) {
		return false
	}
	return true
}

func omittedRenderReplicas(all, selected []backend.Backend) iter.Seq[backend.Backend] {
	return func(yield func(backend.Backend) bool) {
		// The routing caches select a subset of the configured stores.
		if len(selected) == 0 || len(selected) == len(all) {
			return
		}
		clusters := make(map[string]bool)
		seen := make(map[string]bool, len(selected))
		for _, b := range selected {
			_, cluster, _ := b.BackendInfo()
			if cluster != "" {
				clusters[cluster] = true
			}
			seen[b.GetServerAddress()] = true
		}
		for _, b := range all {
			_, cluster, _ := b.BackendInfo()
			if !clusters[cluster] {
				continue
			}
			address := b.GetServerAddress()
			if seen[address] {
				continue
			}
			if !yield(b) {
				return
			}
			seen[address] = true
		}
	}
}

// recoverRoutedRenders retries failed cache-routed fetches against configured
// replicas that discovery omitted. Routing caches are hints, not a complete
// inventory: a peer may have been restarting during the last discovery.
// Existing partial results retain their ordinary fan-in behavior. Discovery
// can supply data or a definite query rejection for a failed fetch.
func recoverRoutedRenders(ctx context.Context, all []backend.Backend, selected [][]backend.Backend, requests []types.RenderRequest,
	replies []backend.GroupedRenderReply, mismatch cfg.RenderReplicaMismatchConfig, lg *zap.Logger) {
	if ctx.Err() != nil {
		return
	}
	choices := make([][]backend.Backend, len(requests))
	retryRequests := append([]types.RenderRequest(nil), requests...)
	any := false
	for i, reply := range replies {
		if len(reply.Metrics) != 0 {
			continue
		}
		unavailable := false
		for _, err := range reply.Errors {
			unavailable = unavailable || backend.ReplicaUnavailable(err)
		}
		if !unavailable {
			continue
		}
		choices[i] = slices.Collect(omittedRenderReplicas(all, selected[i]))
		any = any || len(choices[i]) != 0
		// Bypass both routing caches and let discovery refresh path hints.
		retryRequests[i].PathCacheFiltered = false
		retryRequests[i].FinalReplica = true
	}
	if !any {
		return
	}
	// One parallel batch shares the remaining request deadline across targets.
	recovered := backend.RendersGrouped(ctx, choices, retryRequests, mismatch, lg)
	for i, reply := range recovered {
		if len(reply.Metrics) == 0 {
			if rejection, ok := renderBadRequest(reply.Errors); ok {
				replies[i].Errors = append(replies[i].Errors, rejection)
			}
			continue
		}
		// Literal fetches must be answered by that exact series. An unrelated
		// response must never rescue a required expression input.
		if len(requests[i].Targets) == 1 && literalRenderPath(requests[i].Targets[0]) {
			matches := true
			for _, metric := range reply.Metrics {
				matches = matches && metric.Name == requests[i].Targets[0]
			}
			if !matches {
				continue
			}
		}
		lg.Info("render recovered from a replica omitted by routing caches",
			zap.Strings("targets", requests[i].Targets), zap.Int("selected_backends", len(selected[i])), zap.Int("fallback_backends", len(choices[i])))
		// Actual data for the same fetch recovers availability errors under the
		// existing partial-render contract. No other target's answer is used.
		reply.Errors = nil
		replies[i] = reply
	}
}
