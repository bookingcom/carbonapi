package main

import (
	"fmt"
	"math"
	"net"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"
)

func TestReaderExamples(t *testing.T) {
	for _, tc := range []struct {
		reader, backend, mode string
		split                 time.Duration
		active, queued        int
		backendPort           string
	}{
		{"sealed", "sealed", "", 0, 0, 0, "0"},
		{"history-s3", "history-s3", "", 24 * time.Hour, 16, 48, "0"},
		{"https-groups", "https-backend", "http", 24 * time.Hour, 16, 48, "8081"},
	} {
		t.Run(tc.reader, func(t *testing.T) {
			reader := filepath.Join("examples", tc.reader+".yaml")
			cfg, err := loadConfig(reader)
			if err != nil {
				t.Fatal(err)
			}
			opts := cfg.Prometheus
			if cfg.BackendMode != tc.mode || !cfg.OperatorMetrics || opts.Engine != "strict" ||
				opts.SplitQueriesByInterval != tc.split || opts.Admission.MaxConcurrentQueries != tc.active ||
				opts.Admission.MaxQueuedQueries != tc.queued || len(opts.AllowedTenants) != 1 || opts.AllowedTenants[0] != fixtureTenant {
				t.Fatalf("unexpected reader profile: %+v", cfg)
			}

			arg := ""
			backend := filepath.Join("examples", tc.backend+".toml")
			if tc.mode == "" {
				arg = backend
			}
			if _, err := prepareBackend(cfg, arg); err != nil {
				t.Fatal(err)
			}

			app, err := sealedBackend(backend)
			if err != nil {
				t.Fatal(err)
			}
			if app.Config.Common.MaxCPU != 0 || app.Config.Carbonserver.Listen != "127.0.0.1:"+tc.backendPort ||
				app.Config.V2.PromSelectWorkers != 4 {
				t.Fatal("example did not preserve the documented backend settings")
			}
			families, err := app.PromRegistry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			for _, family := range families {
				if family.GetName() == "config_unknown_keys" {
					if got := family.Metric[0].GetGauge().GetValue(); got != 0 {
						t.Fatalf("example has %v unknown backend keys", got)
					}
					return
				}
			}
			t.Fatal("backend did not report config_unknown_keys")
		})
	}
}

// The sealed reader profile uses four Select workers, a 400-second query timeout, zero range splitting, and 128 MiB and 32 MiB block and postings caches.
func TestPerfSealedReaderProfile(t *testing.T) {
	config, err := loadConfig(filepath.Join("examples", "sealed.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	app, err := sealedBackend(filepath.Join("examples", "sealed.toml"))
	if err != nil {
		t.Fatal(err)
	}
	reader, store := config.Prometheus, app.Config.V2
	if reader.Timeout != 400*time.Second || reader.SplitQueriesByInterval != 0 || store.PromSelectWorkers != 4 ||
		store.PromBlocksCacheBytes != 128<<20 || store.PromPostingsCacheBytes != 32<<20 {
		t.Fatalf("sealed reader timeout = %v, split = %v, workers = %d, block and postings caches = %d, %d",
			reader.Timeout, reader.SplitQueriesByInterval, store.PromSelectWorkers, store.PromBlocksCacheBytes, store.PromPostingsCacheBytes)
	}
}

// The sealed reader profile caps fetched series at 200,000 and sets both evaluator sample and estimated memory ceilings to zero.
func TestPerfSealedReaderQueryCeilings(t *testing.T) {
	config, err := loadConfig(filepath.Join("examples", "sealed.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	reader := config.Prometheus
	if reader.SampleLimit == nil || *reader.SampleLimit != 0 {
		t.Fatal("sealed reader evaluator sample limit must be explicitly zero")
	}
	if reader.MaxFetchedSeries != 200_000 || reader.MaxEstimatedMemoryConsumptionPerQuery != 0 {
		t.Errorf("sealed reader fetched series = %d, estimated memory limit = %d; want 200000 and zero",
			reader.MaxFetchedSeries, reader.MaxEstimatedMemoryConsumptionPerQuery)
	}
}

// The sealed and HTTPS backend profiles budget 2.5 GiB for resident labels.
func TestPerfReaderLabelResidentBudget(t *testing.T) {
	for _, profile := range []string{"sealed", "https-backend"} {
		app, err := sealedBackend(filepath.Join("examples", profile+".toml"))
		if err != nil {
			t.Fatal(err)
		}
		if got := app.Config.V2.PromLabelResidentBytes; got != 5<<29 {
			t.Errorf("%s resident label budget = %d bytes, want 2.5 GiB", profile, got)
		}
	}
}

// The mounted history profile uses four Select workers, 16 cache shards, a two-minute query timeout, and 24-hour range extents.
func TestPerfMountedHistoryProfile(t *testing.T) {
	config, err := loadConfig(filepath.Join("examples", "history-s3.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	app, err := sealedBackend(filepath.Join("examples", "history-s3.toml"))
	if err != nil {
		t.Fatal(err)
	}
	reader, store := config.Prometheus, app.Config.V2
	if reader.Timeout != 2*time.Minute || reader.SplitQueriesByInterval != 24*time.Hour || store.PromSelectWorkers != 4 || store.PromCacheShards != 16 {
		t.Fatalf("mounted history timeout = %v, split = %v, workers = %d, cache shards = %d",
			reader.Timeout, reader.SplitQueriesByInterval, store.PromSelectWorkers, store.PromCacheShards)
	}
}

// The mounted history profile polls every 15 minutes with a one-hour index age limit, a two-hour deletion delay, and a 12-minute startup timeout.
func TestPerfMountedHistoryIntervals(t *testing.T) {
	app, err := sealedBackend(filepath.Join("examples", "history-s3.toml"))
	if err != nil {
		t.Fatal(err)
	}
	history := app.Config.V2.PromHistory
	if history == nil || len(history.Tenants) == 0 {
		t.Fatal("mounted history profile has no tenants")
	}
	for name, tenant := range history.Tenants {
		if tenant.S3 == nil {
			t.Fatalf("tenant %s has no S3 configuration", name)
		}
		if tenant.SyncInterval == nil || tenant.SyncInterval.Duration != 15*time.Minute ||
			tenant.MaxIndexAge == nil || tenant.MaxIndexAge.Duration != time.Hour ||
			tenant.DeletionDelay == nil || tenant.DeletionDelay.Duration != 2*time.Hour ||
			tenant.S3.StartupTimeout == nil || tenant.S3.StartupTimeout.Duration != 12*time.Minute {
			t.Errorf("tenant %s sync interval = %v, max index age = %v, deletion delay = %v, startup timeout = %v",
				name, tenant.SyncInterval, tenant.MaxIndexAge, tenant.DeletionDelay, tenant.S3.StartupTimeout)
		}
	}
}

// The mounted history profile sets lookup, header, page, disk page, and index sections caches to 128 MiB, 1 GiB, 512 MiB, 8 GiB, and 96 GiB respectively.
func TestPerfMountedHistoryCaches(t *testing.T) {
	app, err := sealedBackend(filepath.Join("examples", "history-s3.toml"))
	if err != nil {
		t.Fatal(err)
	}
	history := app.Config.V2.PromHistory
	if history == nil || len(history.Tenants) == 0 {
		t.Fatal("mounted history profile has no tenants")
	}
	for name, tenant := range history.Tenants {
		store := tenant.S3
		if store == nil {
			t.Fatalf("tenant %s has no S3 configuration", name)
		}
		if tenant.IndexLookupCacheBytes != 128<<20 || store.HeaderCacheBytes != 1<<30 || store.PageCacheBytes != 512<<20 ||
			store.DiskPageCacheBytes != 8<<30 || store.IndexSectionsCacheBytes != 96<<30 {
			t.Errorf("tenant %s cache sizes in bytes: lookup = %d, header = %d, page = %d, disk page = %d, index sections = %d",
				name, tenant.IndexLookupCacheBytes, store.HeaderCacheBytes, store.PageCacheBytes, store.DiskPageCacheBytes, store.IndexSectionsCacheBytes)
		}
	}
}

// The HTTPS groups profile uses four Select workers, a two-minute query timeout, 24-hour range extents, and a 512 MiB decoded response ceiling.
func TestPerfHTTPSReaderProfile(t *testing.T) {
	config, err := loadConfig(filepath.Join("examples", "https-groups.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	app, err := sealedBackend(filepath.Join("examples", "https-backend.toml"))
	if err != nil {
		t.Fatal(err)
	}
	reader := config.Prometheus
	if reader.Timeout != 2*time.Minute || reader.SplitQueriesByInterval != 24*time.Hour || app.Config.V2.PromSelectWorkers != 4 {
		t.Fatalf("HTTPS reader timeout = %v, split = %v, workers = %d", reader.Timeout, reader.SplitQueriesByInterval, app.Config.V2.PromSelectWorkers)
	}
	if len(config.BackendGroups) == 0 {
		t.Fatal("HTTPS profile has no backend groups")
	}
	for _, group := range config.BackendGroups {
		if group.MaxResponseBytes != 512<<20 {
			t.Errorf("HTTPS backend response ceiling = %d bytes, want 512 MiB", group.MaxResponseBytes)
		}
	}
}

// The mounted history and HTTPS groups profiles admit 16 active and 48 queued queries.
func TestPerfReaderProfileAdmission(t *testing.T) {
	for _, profile := range []string{"history-s3", "https-groups"} {
		config, err := loadConfig(filepath.Join("examples", profile+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		got := config.Prometheus.Admission
		if got.MaxConcurrentQueries != 16 || got.MaxQueuedQueries != 48 {
			t.Errorf("%s admission = %d active, %d queued, want 16 active and 48 queued", profile, got.MaxConcurrentQueries, got.MaxQueuedQueries)
		}
	}
}

func TestInvalidOperatingSettingsBeforeBind(t *testing.T) {
	// If run binds before validating, it reports address-in-use instead.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	base := fmt.Sprintf("listen: %q\nprometheus:\n  allowed_tenants: [example.team]\n", listener.Addr())
	storage := fmt.Sprintf("prom-parts-path = %q", fixtureRoot(t))
	backend := fmt.Sprintf(sealedConfig, "127.0.0.1:0", storage)
	dir := t.TempDir()
	for _, tc := range []struct {
		name, yaml, toml, env, value, want string
	}{
		{name: "negative CPU", env: "GOMAXPROCS", value: "-1", want: "GOMAXPROCS"},
		{name: "zero CPU", env: "GOMAXPROCS", value: "0", want: "GOMAXPROCS"},
		{name: "CPU overflow", env: "GOMAXPROCS", value: "2147483648", want: "GOMAXPROCS"},
		{name: "bad GC percentage", env: "GOGC", value: "200%", want: "GOGC"},
		{name: "negative GC percentage", env: "GOGC", value: "-2", want: "GOGC"},
		{name: "bad GC budget", toml: "memory-budget = \"nope\"", want: "memory-budget"},
		{name: "negative backend CPU", toml: "max-cpu = -2", want: "common.max-cpu"},
		{name: "negative workers", toml: "prom-select-workers = -1", want: "read and worker budgets"},
		{name: "unknown backend key", toml: "prom-select-worker = 4", want: "unsupported v2.prom-read-only setting"},
		{name: "invalid listener port", yaml: strings.Replace(base, listener.Addr().String(), "127.0.0.1:65536", 1), want: "listen"},
		{name: "invalid listener address", yaml: strings.Replace(base, listener.Addr().String(), "localhost", 1), want: "listen"},
		{name: "unknown reader key", yaml: base + "  max_cpus: 1\n", want: "unknown fields"},
		{name: "invalid admission", yaml: base + "  admission: {max_concurrent_queries: -1}\n", want: "admission limits"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(tc.env, tc.value)
			}
			yaml, toml := base, backend
			if tc.yaml != "" {
				yaml = tc.yaml
			}
			if tc.toml != "" {
				if strings.HasPrefix(tc.toml, "prom-") {
					toml += tc.toml + "\n"
				} else {
					toml = strings.Replace(toml, "max-cpu = 2", tc.toml, 1)
				}
			}
			err := run(t.Context(), writeConfig(t, dir, "reader.yaml", yaml), writeConfig(t, dir, "backend.toml", toml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("startup error = %v, want %q", err, tc.want)
			}
		})
	}
}

// The in-process reader gives Go 70% of an explicit backend memory budget when `GOMEMLIMIT` is unset.
func TestPerfInProcessRuntimePrecedence(t *testing.T) {
	const runtimeCPUs = 3
	const defaultBudget = 256 << 20
	previousCPUs := runtime.GOMAXPROCS(0)
	previousMemory := debug.SetMemoryLimit(-1)
	t.Cleanup(func() {
		runtime.GOMAXPROCS(previousCPUs)
		debug.SetMemoryLimit(previousMemory)
	})
	storage := fmt.Sprintf("prom-parts-path = %q", fixtureRoot(t))
	backend := fmt.Sprintf(sealedConfig, "127.0.0.1:0", storage)
	for _, tc := range []struct {
		name, maxCPU, env   string
		initialMem, wantMem int64
		wantCPUs            int
	}{
		{"backend defaults", "", "", previousMemory, defaultBudget * 70 / 100, 1},
		{"Go CPU and memory", "max-cpu = 0", "96MiB", 96 << 20, 96 << 20, runtimeCPUs},
		{"explicit backend CPU and memory off", "max-cpu = 2", "off", math.MaxInt64, math.MaxInt64, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOMEMLIMIT", tc.env)
			// A changed test environment does not reinitialize Go's runtime.
			runtime.GOMAXPROCS(runtimeCPUs)
			debug.SetMemoryLimit(tc.initialMem)
			settings := fmt.Sprintf("%s\nmemory-budget = %q", tc.maxCPU, "256MiB")
			file := writeConfig(t, t.TempDir(), "backend.toml", strings.Replace(backend, "max-cpu = 2", settings, 1))
			app, err := sealedBackend(file)
			if err != nil {
				t.Fatal(err)
			}
			if err := app.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(app.Stop)
			if cpus, mem := runtime.GOMAXPROCS(0), debug.SetMemoryLimit(-1); cpus != tc.wantCPUs || mem != tc.wantMem {
				t.Fatalf("effective CPU and memory = %d, %d, want %d, %d", cpus, mem, tc.wantCPUs, tc.wantMem)
			}
		})
	}
}
