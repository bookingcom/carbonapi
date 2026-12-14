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

func TestInProcessRuntimePrecedence(t *testing.T) {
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
