package cache

import (
	"bufio"
	"bytes"
	"errors"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/prometheus/client_golang/prometheus"
)

// The in-memory Graphite response cache starts one sampled expiry sweep every ten seconds.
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
			var call bytes.Buffer
			if err := format.Node(&call, files, worker.Call); err != nil {
				t.Fatal(err)
			}
			if got := call.String(); got != "ec.ApproximateCleaner(10 * time.Second)" {
				t.Errorf("expiry sweep = %s, want one approximate cleaner on a 10s interval", got)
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
