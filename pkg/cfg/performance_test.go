package cfg

import (
	"os"
	"testing"
	"time"
	"unsafe"
)

// Default Graphite routing entries survive a minute between queries, and cluster routes are refreshed no later than path routes expire.
func TestPerfRoutingCacheLifetime(t *testing.T) {
	config := DefaultZipperConfig()
	path := time.Duration(config.ExpireDelaySec) * time.Second
	cluster := time.Duration(config.InternalRoutingCache) * time.Second
	if cluster <= time.Minute || path < cluster {
		t.Errorf("routing lifetimes: cluster = %v, path = %v; want 1m < cluster <= path", cluster, path)
	}
}

// Default Graphite frontend and backend request deadlines are positive and no longer than ten seconds.
func TestPerfGlobalTimeoutBudget(t *testing.T) {
	for name, deadline := range map[string]time.Duration{
		"frontend": DefaultAPIConfig().Timeouts.Global,
		"backend":  DefaultZipperConfig().Timeouts.Global,
	} {
		if deadline <= 0 || deadline > 10*time.Second {
			t.Errorf("%s request deadline = %v, want (0, 10s]", name, deadline)
		}
	}
}

// Default Graphite backend connection pools span the gap between minutely query bursts.
func TestPerfIdlePoolSpansQueryBursts(t *testing.T) {
	for name, config := range map[string]Zipper{"default": DefaultZipperConfig(), "example": perfZipperExample(t)} {
		if got := config.IdleConnTimeout; got != 0 && got <= time.Minute {
			t.Errorf("%s idle pool closes after %v, before the next minutely query burst", name, got)
		}
	}
}

// Default Graphite gRPC receive credit fits a 1 MiB response without replenishment, with a per-stream window no larger than the per-connection window and at most 4 MiB of initial credit per connection.
func TestPerfGRPCReceiveCredit(t *testing.T) {
	config := DefaultCommonConfig()
	stream, connection := config.GrpcInitialWindowSize, config.GrpcInitialConnWindowSize
	if stream < 1<<20 || stream > connection || connection > 4<<20 {
		t.Errorf("initial gRPC credit: stream = %d, connection = %d; want 1 MiB <= stream <= connection <= 4 MiB", stream, connection)
	}
}

// Default Graphite render dispatch fits one full upstream concurrency window in either queue tier and uses at most 16 MiB of frontend queue slots.
func TestPerfRenderDispatchHeadroom(t *testing.T) {
	config := DefaultAPIConfig()
	backendSlots := DefaultCommonConfig().BackendQueueSize
	upstream := config.MaxConcurrentUpstreamRequests
	if config.ProcWorkers <= 0 || upstream <= 0 || upstream > config.QueueSize || upstream > backendSlots {
		t.Errorf("render dispatch has %d workers, %d upstream requests, and %d frontend / %d backend slots; want positive workers and room for one upstream window in each tier",
			config.ProcWorkers, upstream, config.QueueSize, backendSlots)
	}
	if bytes := 2 * int64(config.QueueSize) * int64(unsafe.Sizeof(uintptr(0))); bytes > 16<<20 {
		t.Errorf("frontend dispatch queues reserve %d bytes, want at most 16 MiB", bytes)
	}
}

// Default Graphite rendering spends at most one second waiting for a slow replica once the other groups cover it.
func TestPerfSlowReplicaWaitBudget(t *testing.T) {
	for name, config := range map[string]Zipper{"default": DefaultZipperConfig(), "example": perfZipperExample(t)} {
		if wait := config.Timeouts.SlowReplicaGrace; wait <= 0 || wait > time.Second {
			t.Errorf("%s covered replica grace = %v, want (0, 1s]; zero disables the cutoff", name, wait)
		}
	}
}

func perfZipperExample(t *testing.T) Zipper {
	t.Helper()
	file, err := os.Open("../../config/carbonzipper.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	config, err := ParseZipperConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	return config
}
