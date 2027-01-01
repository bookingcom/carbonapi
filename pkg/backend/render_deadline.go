package backend

import (
	"context"
	"time"

	"github.com/bookingcom/carbonapi/pkg/util"
)

// Bound queueing, first replies and connect retries together, leaving the
// caller time to merge and evaluate healthy replica data before its deadline.
func renderAttemptContext(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := 5 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/2)
	}
	return util.WithRenderTimeout(ctx, budget)
}
