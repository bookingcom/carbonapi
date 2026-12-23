package util

import (
	"context"
	"time"
)

type renderBatchContext struct {
	context.Context
	maxTargets int
	stable     bool
	identity   *renderBatchContext
}

// WithStableRenderBatch marks an atomically queued, complete literal group.
func WithStableRenderBatch(ctx context.Context, targets int) context.Context {
	return &renderBatchContext{Context: ctx, maxTargets: targets, stable: true}
}

func StableRenderBatch(ctx context.Context) bool {
	c, ok := ctx.(*renderBatchContext)
	return ok && c.stable
}

// WithRenderBatch marks one glob expansion for opportunistic backend batching.
// Only requests carrying this exact context can share an HTTP/gRPC request;
// independent deadlines and clients never share a batch.
func WithRenderBatch(ctx context.Context, maxTargets int) context.Context {
	if maxTargets <= 1 {
		return ctx
	}
	return &renderBatchContext{Context: ctx, maxTargets: maxTargets}
}

// RenderBatch identifies the expansion and its configured target limit.
// Wrapping its context again disables coalescing rather than sharing deadlines.
func RenderBatch(ctx context.Context) (id any, maxTargets int) {
	if c, ok := ctx.(*renderBatchContext); ok {
		if c.identity != nil {
			return c.identity, c.maxTargets
		}
		return c, c.maxTargets
	}
	return nil, 1
}

// WithRenderTimeout preserves a known expansion identity while bounding its
// backend attempts. Arbitrary context wrapping still disables coalescing.
func WithRenderTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	bounded, cancel := context.WithTimeout(ctx, timeout)
	if c, ok := ctx.(*renderBatchContext); ok {
		identity := c
		if c.identity != nil {
			identity = c.identity
		}
		return &renderBatchContext{Context: bounded, maxTargets: c.maxTargets, stable: c.stable, identity: identity}, cancel
	}
	return bounded, cancel
}
