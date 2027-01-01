package cfg

import (
	"strings"
	"testing"
	"time"
)

func TestParseAPIConfig(t *testing.T) {
	DEBUG = true

	var input = `
listen: ":8081"
backends:
    - "http://localhost:8000"

maxProcs: 16
timeouts:
    connect: "200ms"
    global: "600s"
    afterStarted: "600s"
concurrencyLimit: 1024
keepAliveInterval: "30s"
maxIdleConnsPerHost: 512
expireDelaySec: 0

buckets: 10
graphite:
    host: "localhost:3002"
    interval: "60s"
    prefix: "carbon.api"
    pattern: "{prefix}.{fqdn}"

resolveGlobs: 100

cache:
   type: "memcache"
   size_mb: 0
   defaultTimeoutSec: 60
   memcachedServers:
       - host1:1234
       - host2:1234
tz: "UTC+1,3600"
pidFile: "/var/run/carbonapi/carbonapi.pid"
ignoreClientTimeout: true

loggerConfig:
  outputPaths: ["/var/log/carbonapi/carbonapi.log"]
  level: "info"
  encoding: "json"
`

	r := strings.NewReader(input)
	got, err := ParseAPIConfig(r)
	if err != nil {
		t.Fatal(err)
	}

	defaults := DefaultAPIConfig()
	expected := API{
		Zipper: Zipper{
			Common: Common{
				Listen: ":8081",
				Backends: []string{
					"http://localhost:8000",
				},

				MaxProcs: 16,
				Timeouts: Timeouts{
					Global:           10 * time.Minute,
					AfterStarted:     10 * time.Minute,
					Connect:          200 * time.Millisecond,
					ConnectRetry:     defaults.Timeouts.ConnectRetry,
					SlowReplicaGrace: defaults.Timeouts.SlowReplicaGrace,
				},
				ConcurrencyLimitPerServer: 1024,
				KeepAliveInterval:         30 * time.Second,
				MaxIdleConnsPerHost:       512,
				IdleConnTimeout:           defaults.IdleConnTimeout,

				ExpireDelaySec:             0,
				GraphiteWeb09Compatibility: false,

				Buckets: 10,
				Graphite: GraphiteConfig{
					Pattern:  "{prefix}.{fqdn}",
					Host:     "localhost:3002",
					Interval: 60 * time.Second,
					Prefix:   "carbon.api",
				},
			},
		},

		ResolveGlobs: 100,
		Cache: CacheConfig{
			Type: "memcache",
			Size: 0,
			MemcachedServers: []string{
				"host1:1234",
				"host2:1234",
			},
			DefaultTimeoutSec: 60,
		},
		TimezoneString: "UTC+1,3600",
		PidFile:        "/var/run/carbonapi/carbonapi.pid",

		IgnoreClientTimeout: true,
	}

	if !eqCommon(got.Common, expected.Common) {
		t.Fatalf("Didn't parse expected struct from config\nGot: %v\nExp: %v", got, expected)
	}
}

func TestParseUpstreamAPIConfig(t *testing.T) {
	DEBUG = true

	var input = `
listen: ":8081"
concurency: 1024
cache:
   type: "memcache"
   size_mb: 0
   defaultTimeoutSec: 60
   memcachedServers:
       - host1:1234
       - host2:1234
cpus: 16
tz: "UTC+1,3600"
resolveGlobs: 100
ignoreClientTimeout: true
graphite:
    host: "localhost:3002"
    interval: "60s"
    prefix: "carbon.api"
    pattern: "{prefix}.{fqdn}"
idleConnections: 1024
pidFile: "/var/run/carbonapi/carbonapi.pid"
upstreams:
    buckets: 10
    timeouts:
        connect: "200ms"
        global: "600s"
        afterStarted: "600s"
    concurrencyLimit: 1024
    keepAliveInterval: "30s"
    maxIdleConnsPerHost: 1024
    backends:
        - "http://localhost:8000"
expireDelaySec: 0
loggerConfig:
  outputPaths: ["/var/log/carbonapi/carbonapi.log"]
  level: "info"
  encoding: "json"
`

	r := strings.NewReader(input)
	got, err := ParseAPIConfig(r)
	if err != nil {
		t.Fatal(err)
	}

	defaults := DefaultAPIConfig()
	expected := API{
		Zipper: Zipper{
			Common: Common{
				Listen: ":8081",
				Backends: []string{
					"http://localhost:8000",
				},

				MaxProcs: 16,
				Timeouts: Timeouts{
					Global:           10 * time.Minute,
					AfterStarted:     10 * time.Minute,
					Connect:          200 * time.Millisecond,
					ConnectRetry:     defaults.Timeouts.ConnectRetry,
					SlowReplicaGrace: defaults.Timeouts.SlowReplicaGrace,
				},
				ConcurrencyLimitPerServer: 1024,
				KeepAliveInterval:         30 * time.Second,
				MaxIdleConnsPerHost:       1024,
				IdleConnTimeout:           defaults.IdleConnTimeout,

				ExpireDelaySec:             0,
				GraphiteWeb09Compatibility: false,

				Buckets: 10,
				Graphite: GraphiteConfig{
					Pattern:  "{prefix}.{fqdn}",
					Host:     "localhost:3002",
					Interval: 60 * time.Second,
					Prefix:   "carbon.api",
				},
			},
		},

		ResolveGlobs: 100,
		Cache: CacheConfig{
			Type: "memcache",
			Size: 0,
			MemcachedServers: []string{
				"host1:1234",
				"host2:1234",
			},
			DefaultTimeoutSec: 60,
		},
		TimezoneString: "UTC+1,3600",
		PidFile:        "/var/run/carbonapi/carbonapi.pid",

		IgnoreClientTimeout: true,
	}

	if !eqCommon(got.Common, expected.Common) {
		t.Fatalf("Didn't parse expected struct from config\nGot: %v\nExp: %v", got, expected)
	}
}
