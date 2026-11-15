package util

import (
	"context"
	"testing"
	"time"
)

func TestRenderTimeoutPreservesExpansion(t *testing.T) {
	parent := WithRenderBatch(context.Background(), 4)
	id, n := RenderBatch(parent)
	a, ca := WithRenderTimeout(parent, time.Second)
	defer ca()
	b, cb := WithRenderTimeout(parent, time.Second)
	defer cb()
	aid, an := RenderBatch(a)
	bid, bn := RenderBatch(b)
	if aid != id || bid != id || an != n || bn != n {
		t.Fatal("deadline split one expansion")
	}
	other := WithRenderBatch(context.Background(), 4)
	oid, _ := RenderBatch(other)
	if oid == id {
		t.Fatal("independent expansions share identity")
	}
	wrapped, cancel := context.WithCancel(parent)
	defer cancel()
	if wid, _ := RenderBatch(wrapped); wid != nil {
		t.Fatal("arbitrary wrapping enabled batching")
	}
}
