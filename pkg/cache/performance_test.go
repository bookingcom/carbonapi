package cache

import (
	"bufio"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bradfitz/gomemcache/memcache"
	"github.com/prometheus/client_golang/prometheus"
)

// Default Graphite response caching serves entries for at most a minute, adds at most 50 milliseconds per replicated cache lookup, and bounds each replica's connection time and idle pool to one second and 50 connections.
func TestPerfResponseCacheBudgets(t *testing.T) {
	settings := cfg.DefaultAPIConfig().Cache
	if settings.DefaultTimeoutSec <= 0 || settings.DefaultTimeoutSec > 60 {
		t.Errorf("response freshness budget = %ds, want (0, 60s]", settings.DefaultTimeoutSec)
	}
	metric := prometheus.CounterOpts{Name: "cache_operations_total"}
	cache := NewReplicatedMemcached("test", settings.QueryTimeoutMs, settings.MemcachedTimeoutMs, settings.MemcachedMaxIdleConns,
		prometheus.NewCounterVec(metric, []string{"operation"}),
		prometheus.NewCounterVec(metric, []string{"operation", "status"}),
		prometheus.NewCounter(metric), "127.0.0.1:11211").(*ReplicatedMemcached)
	replica := cache.instances[0]
	if replica.Timeout > time.Second || replica.MaxIdleConns > 50 {
		t.Errorf("replica socket budget = %v, idle pool cap = %d; want at most 1s and 50 connections", replica.Timeout, replica.MaxIdleConns)
	}
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		cache.instances[0] = memcache.NewFromSelector(blockedCacheReplica{release: release})
		start := time.Now()
		_, err := cache.Get("key")
		if elapsed := time.Since(start); err == nil || elapsed <= 0 || elapsed > 50*time.Millisecond {
			t.Errorf("hung cache lookup returned %v after %v, want a timeout within 50ms", err, elapsed)
		}
	})
}

// Each in-memory Graphite response cache uses one sampled expiry worker rather than scanning the whole cache under one lock.
func TestPerfResponseCacheExpirySweep(t *testing.T) {
	files := token.NewFileSet()
	source, err := parser.ParseFile(files, "cache.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var sweeps int
	for _, declaration := range source.Decls {
		constructor, ok := declaration.(*ast.FuncDecl)
		if !ok || constructor.Name.Name != "NewExpireCache" {
			continue
		}
		for _, statement := range constructor.Body.List {
			worker, ok := statement.(*ast.GoStmt)
			if !ok {
				continue
			}
			sweeps++
			method, ok := worker.Call.Fun.(*ast.SelectorExpr)
			if !ok || method.Sel.Name != "ApproximateCleaner" {
				t.Errorf("expiry worker at %s does not use sampled cleanup", files.Position(worker.Pos()))
			}
		}
	}
	if sweeps != 1 {
		t.Fatalf("expiry sweep workers = %d, want one", sweeps)
	}
}

type blockedCacheReplica struct {
	memcache.ServerSelector
	release <-chan struct{}
}

func (replica blockedCacheReplica) PickServer(string) (net.Addr, error) {
	<-replica.release
	return nil, memcache.ErrNoServers
}

// Replicated memcached returns the first valid miss without waiting for a second replica to answer.
func TestPerfReplicatedMemcache(t *testing.T) {
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "mc"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	served := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			served <- err
			return
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			served <- err
			return
		}
		if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
			served <- err
			return
		}
		_, err = io.WriteString(conn, "END\r\n")
		served <- err
	}()

	release := make(chan struct{})
	defer close(release)
	metric := prometheus.CounterOpts{Name: "cache_operations_total"}
	cache := NewReplicatedMemcached("test", 750, 1000, 1,
		prometheus.NewCounterVec(metric, []string{"operation"}),
		prometheus.NewCounterVec(metric, []string{"operation", "status"}),
		prometheus.NewCounter(metric), listener.Addr().String()).(*ReplicatedMemcached)
	defer cache.instances[0].Close()
	cache.instances = append(cache.instances, memcache.NewFromSelector(blockedCacheReplica{release: release}))
	if _, err := cache.Get("key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("first valid miss returned %v while the second replica was blocked", err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}
