package carbonapi

import (
	"context"

	"github.com/bookingcom/carbonapi/pkg/backend"
	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/types"
	"go.uber.org/zap"
)

// A single selected store still needs the short budget when cached routing
// can fall back to another store of the same cluster.
func finalRenderReplica(all, selected []backend.Backend) bool {
	if len(selected) != 1 {
		return false
	}
	_, cluster, _ := selected[0].BackendInfo()
	if cluster == "" {
		return true
	}
	address := selected[0].GetServerAddress()
	for _, b := range all {
		_, other, _ := b.BackendInfo()
		if other == cluster && b.GetServerAddress() != address {
			return false
		}
	}
	return true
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
		clusters := make(map[string]bool)
		seen := make(map[string]bool, len(selected[i]))
		for _, b := range selected[i] {
			_, cluster, _ := b.BackendInfo()
			if cluster != "" {
				clusters[cluster] = true
			}
			seen[b.GetServerAddress()] = true
		}
		for _, b := range all {
			_, cluster, _ := b.BackendInfo()
			if clusters[cluster] && !seen[b.GetServerAddress()] {
				choices[i] = append(choices[i], b)
				seen[b.GetServerAddress()] = true
			}
		}
		any = any || len(choices[i]) != 0
		// Bypass both routing caches and let discovery refresh path hints.
		retryRequests[i].PathCacheFiltered = false
		retryRequests[i].FinalReplica = len(choices[i]) == 1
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
