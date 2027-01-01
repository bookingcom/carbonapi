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
		backendPort           string
	}{
		{"sealed", "sealed", "", "0"},
		{"history-s3", "history-s3", "", "0"},
		{"https-groups", "https-backend", "http", "8081"},
	} {
		t.Run(tc.reader, func(t *testing.T) {
			reader := filepath.Join("examples", tc.reader+".yaml")
			cfg, err := loadConfig(reader)
			if err != nil {
				t.Fatal(err)
			}
			opts := cfg.Prometheus
			if cfg.BackendMode != tc.mode || !cfg.OperatorMetrics || opts.Engine != "strict" ||
				len(opts.AllowedTenants) != 1 || opts.AllowedTenants[0] != fixtureTenant {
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
			if app.Config.Common.MaxCPU != 0 || app.Config.Carbonserver.Listen != "127.0.0.1:"+tc.backendPort {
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

// The sealed reader profile evaluates a range without splitting it, limits evaluation time to 400 seconds and Select fan-out to four concurrent workers, and budgets at most 160 MiB for block and postings caches combined.
func TestPerfSealedReaderEnvelope(t *testing.T) {
	config, err := loadConfig(filepath.Join("examples", "sealed.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	app, err := sealedBackend(filepath.Join("examples", "sealed.toml"))
	if err != nil {
		t.Fatal(err)
	}
	reader, store := config.Prometheus, app.Config.V2
	if reader.Timeout <= 0 || reader.Timeout > 400*time.Second || reader.SplitQueriesByInterval != 0 || store.PromSelectWorkers <= 0 || store.PromSelectWorkers > 4 {
		t.Errorf("sealed reader deadline = %v, split = %v, workers = %d; want at most 400s, an unsplit range and at most four workers",
			reader.Timeout, reader.SplitQueriesByInterval, store.PromSelectWorkers)
	}
	if !perfFitsCacheBudget(160<<20, store.PromBlocksCacheBytes, store.PromPostingsCacheBytes) {
		t.Errorf("sealed reader block and postings budgets = %d and %d bytes, want at most 160 MiB combined", store.PromBlocksCacheBytes, store.PromPostingsCacheBytes)
	}
}

// The sealed reader profile bounds source reads to at most 200,000 series without applying a second sample or estimated memory ceiling during evaluation.
func TestPerfSealedReaderFetchBudget(t *testing.T) {
	config, err := loadConfig(filepath.Join("examples", "sealed.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	reader := config.Prometheus
	if reader.SampleLimit == nil || *reader.SampleLimit != 0 {
		t.Fatal("sealed reader evaluator sample limit must be explicitly zero")
	}
	if reader.MaxFetchedSeries <= 0 || reader.MaxFetchedSeries > 200_000 || reader.MaxEstimatedMemoryConsumptionPerQuery != 0 {
		t.Errorf("sealed reader fetched series = %d, estimated memory limit = %d; want a positive source budget of at most 200000 and no evaluator memory ceiling",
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
		if got := app.Config.V2.PromLabelResidentBytes; got <= 0 || got > 5<<29 {
			t.Errorf("%s resident label budget = %d bytes, want a positive budget of at most 2.5 GiB", profile, got)
		}
	}
}

// The mounted history and HTTPS groups profiles limit queries to two minutes and Select fan-out to four concurrent workers, keep range extents within UTC days, and provide at least one cache shard per worker for mounted history or cap decoded responses at 512 MiB for HTTPS.
func TestPerfReaderExtentBudgets(t *testing.T) {
	for _, profile := range []struct{ reader, store string }{{"history-s3", "history-s3"}, {"https-groups", "https-backend"}} {
		t.Run(profile.reader, func(t *testing.T) {
			config, err := loadConfig(filepath.Join("examples", profile.reader+".yaml"))
			if err != nil {
				t.Fatal(err)
			}
			app, err := sealedBackend(filepath.Join("examples", profile.store+".toml"))
			if err != nil {
				t.Fatal(err)
			}
			reader, store := config.Prometheus, app.Config.V2
			if reader.Timeout <= 0 || reader.Timeout > 2*time.Minute || store.PromSelectWorkers <= 0 || store.PromSelectWorkers > 4 {
				t.Errorf("query deadline = %v, Select workers = %d; want positive limits of at most 2m and four workers", reader.Timeout, store.PromSelectWorkers)
			}
			if extent := reader.SplitQueriesByInterval; extent <= 0 || (24*time.Hour)%extent != 0 {
				t.Errorf("range extent = %v, want a positive divisor of one UTC day", extent)
			}
			if profile.reader == "history-s3" {
				if store.PromCacheShards < store.PromSelectWorkers {
					t.Errorf("mounted history has %d cache shards for %d Select workers", store.PromCacheShards, store.PromSelectWorkers)
				}
				return
			}
			if len(config.BackendGroups) == 0 {
				t.Fatal("HTTPS profile has no backend groups")
			}
			for _, group := range config.BackendGroups {
				if limit := group.MaxResponseBytes; limit <= 0 || limit > 512<<20 {
					t.Errorf("HTTPS decoded response budget = %d bytes, want a positive budget of at most 512 MiB", limit)
				}
			}
		})
	}
}

// The mounted history profile budgets at least four refresh opportunities before an index ages out, keeps deletion visibility longer than that age limit, and bounds startup to one refresh interval.
func TestPerfMountedHistoryRefreshHeadroom(t *testing.T) {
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
		if tenant.SyncInterval == nil || tenant.MaxIndexAge == nil || tenant.DeletionDelay == nil || tenant.S3.StartupTimeout == nil {
			t.Fatalf("tenant %s must specify index refresh, age, deletion and startup budgets", name)
		}
		refresh, age, deletion, startup := tenant.SyncInterval.Duration, tenant.MaxIndexAge.Duration, tenant.DeletionDelay.Duration, tenant.S3.StartupTimeout.Duration
		if refresh <= 0 || refresh > age/4 || age >= deletion || startup <= 0 || startup > refresh {
			t.Errorf("tenant %s refresh = %v, max index age = %v, deletion delay = %v, startup = %v; want 0 < refresh <= age/4, age < deletion, and 0 < startup <= refresh",
				name, refresh, age, deletion, startup)
		}
	}
}

// The mounted history profile budgets at most 640 MiB of RAM and 105 GiB of disk cache per mount.
func TestPerfMountedHistoryCacheEnvelopes(t *testing.T) {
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
		if !perfFitsCacheBudget(640<<20, tenant.IndexLookupCacheBytes, store.PageCacheBytes) {
			t.Errorf("tenant %s lookup and RAM page budgets = %d and %d bytes, want at most 640 MiB combined", name, tenant.IndexLookupCacheBytes, store.PageCacheBytes)
		}
		if !perfFitsCacheBudget(105<<30, store.HeaderCacheBytes, store.DiskPageCacheBytes, store.IndexSectionsCacheBytes) {
			t.Errorf("tenant %s header, disk page and index section budgets = %d, %d and %d bytes, want at most 105 GiB combined",
				name, store.HeaderCacheBytes, store.DiskPageCacheBytes, store.IndexSectionsCacheBytes)
		}
	}
}

func perfFitsCacheBudget(remaining int64, caches ...int64) bool {
	for _, cache := range caches {
		if cache <= 0 || cache > remaining {
			return false
		}
		remaining -= cache
	}
	return true
}

// The mounted history and HTTPS groups profiles cap active queries at 16 and the total of active and queued queries at 64.
func TestPerfReaderProfileAdmission(t *testing.T) {
	for _, profile := range []string{"history-s3", "https-groups"} {
		config, err := loadConfig(filepath.Join("examples", profile+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		got := config.Prometheus.Admission
		if got.MaxConcurrentQueries <= 0 || got.MaxConcurrentQueries > 16 || got.MaxQueuedQueries > 64-got.MaxConcurrentQueries {
			t.Errorf("%s admission = %d active, %d queued; want a positive active cap of at most 16 and at most 64 admitted in total", profile, got.MaxConcurrentQueries, got.MaxQueuedQueries)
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
