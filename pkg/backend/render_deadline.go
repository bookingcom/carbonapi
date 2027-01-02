package backend

import (
	"context"
	"time"

	"github.com/bookingcom/carbonapi/pkg/util"
)

// Bound queueing, first replies and connect retries together when there are
// other replicas. A sole final replica can use the caller deadline without
// spending the remaining budget reissuing the same fetch.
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
