package cfg

import (
	"os"
	"testing"
	"time"

	"gopkg.in/yaml.v2"
)

// Graphite renders default to a batch size of one to preserve store cache locality.
func TestPerfRenderBatchDefault(t *testing.T) {
	if got := DefaultAPIConfig().RenderBatchSize; got != 1 {
		t.Errorf("default batch size = %d, want 1", got)
	}
	file, err := os.Open("../../config/carbonapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var config struct {
		RenderBatchSize int `yaml:"renderBatchSize"`
	}
	if err := yaml.NewDecoder(file).Decode(&config); err != nil {
		t.Fatal(err)
	}
	if config.RenderBatchSize != 1 {
		t.Errorf("example batch size = %d, want 1", config.RenderBatchSize)
	}
}

// Graphite defaults to a 600-second path cache expiry and a 300-second cluster routing cache expiry.
func TestPerfRoutingCacheDefaults(t *testing.T) {
	config := DefaultCommonConfig()
	if config.ExpireDelaySec != 600 || config.InternalRoutingCache != 300 {
		t.Errorf("default path and cluster expiry = %ds and %ds, want 600s and 300s",
			config.ExpireDelaySec, config.InternalRoutingCache)
	}
}

// Graphite defaults to a 60-second response cache lifetime and replicated memcached budgets of 50 milliseconds per lookup, one second per connection, and 50 idle connections per replica.
func TestPerfResponseCacheDefaults(t *testing.T) {
	config := DefaultAPIConfig().Cache
	if config.DefaultTimeoutSec != 60 || config.QueryTimeoutMs != 50 || config.MemcachedTimeoutMs != 1000 || config.MemcachedMaxIdleConns != 50 {
		t.Errorf("default response cache settings = %+v", config)
	}
}

// Graphite frontend and backend requests default to a ten-second global timeout.
func TestPerfGlobalTimeoutDefault(t *testing.T) {
	if got := DefaultAPIConfig().Timeouts.Global; got != 10*time.Second {
		t.Errorf("frontend global timeout = %v, want 10s", got)
	}
	if got := DefaultZipperConfig().Timeouts.Global; got != 10*time.Second {
		t.Errorf("backend global timeout = %v, want 10s", got)
	}
}

// Graphite backend connections default to a 90-second idle timeout.
func TestPerfIdleConnTimeoutDefault(t *testing.T) {
	if got := DefaultCommonConfig().IdleConnTimeout; got != 90*time.Second {
		t.Errorf("default idle timeout = %v, want 90s", got)
	}
	if got := perfZipperExample(t).IdleConnTimeout; got != 90*time.Second {
		t.Errorf("example idle timeout = %v, want 90s", got)
	}
}

// Graphite reloads default to warming 64 connections per HTTP backend within a five-second startup budget.
func TestPerfPrewarmDefaults(t *testing.T) {
	config := DefaultCommonConfig()
	if config.PrewarmConnsPerBackend != 64 || config.PrewarmTimeout != 5*time.Second {
		t.Errorf("default prewarm = %d connections in %v, want 64 in 5s", config.PrewarmConnsPerBackend, config.PrewarmTimeout)
	}
}

// Graphite gRPC stream and connection flow-control windows both default to 4 MiB.
func TestPerfGRPCWindowDefaults(t *testing.T) {
	config := DefaultCommonConfig()
	if config.GrpcInitialWindowSize != 4<<20 || config.GrpcInitialConnWindowSize != 4<<20 {
		t.Errorf("gRPC stream and connection windows = %d and %d bytes", config.GrpcInitialWindowSize, config.GrpcInitialConnWindowSize)
	}
}

// Graphite render dispatch defaults to four workers, 20,000 concurrent upstream requests, and 1,000,000 frontend and 100,000 backend queue slots.
func TestPerfRenderDispatchDefaults(t *testing.T) {
	config := DefaultAPIConfig()
	if config.ProcWorkers != 4 || config.MaxConcurrentUpstreamRequests != 20_000 || config.QueueSize != 1_000_000 {
		t.Errorf("render dispatch workers = %d, concurrency = %d, queue = %d", config.ProcWorkers, config.MaxConcurrentUpstreamRequests, config.QueueSize)
	}
	if slots := DefaultCommonConfig().BackendQueueSize; slots != 100_000 {
		t.Errorf("backend queue size = %d, want 100000", slots)
	}
}

// Graphite render dispatch defaults to a slow queue threshold of more than 10,000 metrics.
func TestPerfLargeRequestThreshold(t *testing.T) {
	if threshold := DefaultAPIConfig().LargeReqSize; threshold != 10_000 {
		t.Errorf("slow queue threshold = %d, want 10000", threshold)
	}
}

// Graphite renders default to a one-second grace period for a slow replica group after the other groups cover it.
func TestPerfSlowReplicaGraceDefault(t *testing.T) {
	if got := DefaultCommonConfig().Timeouts.SlowReplicaGrace; got != time.Second {
		t.Errorf("default slow replica grace = %v, want 1s", got)
	}
	if got := perfZipperExample(t).Timeouts.SlowReplicaGrace; got != time.Second {
		t.Errorf("example slow replica grace = %v, want 1s", got)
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
