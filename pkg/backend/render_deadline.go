package backend

import (
	"context"
	"time"

	"github.com/bookingcom/carbonapi/pkg/util"
)

// Bound first attempts to leave time for replica rediscovery. On the final
// pass they may use the caller deadline. Connect retries always stay capped.
func renderAttemptContexts(ctx context.Context, finalReplica bool) (first, retry context.Context, cancel context.CancelFunc) {
	budget := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/2)
		if finalReplica {
			// A capped retry cannot join an uncapped batch from this request.
			retry, cancel := context.WithTimeout(ctx, budget)
			return ctx, retry, cancel
		}
	}
	attempt, cancel := util.WithRenderTimeout(ctx, budget)
	return attempt, attempt, cancel
}
