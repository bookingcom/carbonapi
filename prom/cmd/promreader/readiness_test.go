package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/prom"
)

func TestReadinessProbeConfig(t *testing.T) {
	const common = "listen: '127.0.0.1:0'\nprometheus:\n  allowed_tenants: [example.team, example.other]\n"
	dir := t.TempDir()
	for _, tc := range []struct {
		name, config, wantError string
		want                    []readinessProbeConfig
	}{
		{name: "unset"},
		{name: "single", config: "readiness_probe: {tenant: example.team, query: up}\n",
			want: []readinessProbeConfig{{"example.team", "up", defaultProbeTimeout, defaultProbeInterval}}},
		{name: "multiple", config: "readiness_probe:\n - {tenant: example.team, query: up, timeout: 1s, interval: 3s}\n - {tenant: example.other, query: process_cpu_seconds_total}\n",
			want: []readinessProbeConfig{{"example.team", "up", time.Second, 3 * time.Second}, {"example.other", "process_cpu_seconds_total", defaultProbeTimeout, defaultProbeInterval}}},
		{name: "unauthorized tenant", config: "readiness_probe: {tenant: other, query: up}\n", wantError: "must be in prometheus.allowed_tenants"},
		{name: "duplicate", config: "readiness_probe: [{tenant: example.team, query: up}, {tenant: example.team, query: up}]\n", wantError: "at most once"},
		{name: "empty query", config: "readiness_probe: {tenant: example.team, query: ' '}\n", wantError: "query is required"},
		{name: "negative duration", config: "readiness_probe: {tenant: example.team, query: up, timeout: -1s}\n", wantError: "positive timeout"},
		{name: "timeout exceeds interval", config: "readiness_probe: {tenant: example.team, query: up, timeout: 3s, interval: 1s}\n", wantError: "no greater than the interval"},
		{name: "unknown field", config: "readiness_probe: {tenant: example.team, query: up, extra: value}\n", wantError: "unknown fields"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := loadConfig(writeConfig(t, dir, "ready.yml", common+tc.config))
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("loadConfig returned %v, want %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(cfg.ReadinessProbes) != len(tc.want) {
				t.Fatalf("probes = %v, want %v", cfg.ReadinessProbes, tc.want)
			}
			for i, probe := range cfg.ReadinessProbes {
				if probe != tc.want[i] {
					t.Fatalf("probe %d = %+v, want %+v", i, probe, tc.want[i])
				}
			}
		})
	}
}

// A hung default Prometheus readiness probe occupies at most two seconds and no more than half of its check cycle, with a new check starting within ten seconds for a backend or one minute for a tenant.
func TestPerfReadinessProbeBudget(t *testing.T) {
	const yaml = "listen: '127.0.0.1:0'\nprometheus:\n  allowed_tenants: [example.team]\nreadiness_probe: {tenant: example.team, query: up}\n"
	config, err := loadConfig(writeConfig(t, t.TempDir(), "reader.yaml", yaml))
	if err != nil {
		t.Fatal(err)
	}
	if len(config.ReadinessProbes) != 1 {
		t.Fatal("expected one tenant readiness probe in the rendered config")
	}
	probe := config.ReadinessProbes[0]
	for _, check := range []struct {
		name                     string
		interval, timeout, cycle time.Duration
	}{
		{"backend", backendCheckInterval, backendCheckTimeout, 10 * time.Second},
		{"tenant", probe.Interval, probe.Timeout, time.Minute},
	} {
		t.Run(check.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				starts := make(chan time.Time)
				finishes := make(chan time.Time)
				var status atomic.Uint32
				go pollReadiness(ctx, check.interval, check.timeout, func(attempt context.Context) bool {
					select {
					case starts <- time.Now():
					case <-ctx.Done():
						return false
					}
					<-attempt.Done()
					select {
					case finishes <- time.Now():
					case <-ctx.Done():
					}
					return false
				}, &status)
				start := <-starts
				busy := (<-finishes).Sub(start)
				cycle := (<-starts).Sub(start)
				if busy <= 0 || busy > 2*time.Second || busy > cycle-busy || cycle > check.cycle || status.Load() != uint32(readinessTimedOut) {
					t.Errorf("hung %s probe occupied %v of a %v cycle (status %d); want a timeout in (0, 2s], at most half the cycle, and a cycle of at most %v",
						check.name, busy, cycle, status.Load(), check.cycle)
				}
			})
		})
	}
}

func TestReadinessWaitsForHistory(t *testing.T) {
	historyErr := errors.New("history tenant: bucket index corrupted")
	ready := &readiness{historyReady: func() error { return historyErr }}
	checkReaderReady(t, ready, 503, "backend is starting\n")
	ready.backend.Store(uint32(readinessOK))
	checkReaderReady(t, ready, 503, "history tenant: bucket index corrupted\n")
	historyErr = nil
	checkReaderReady(t, ready, 200, "ready")
}

func TestReadinessBeforeBackendStarts(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	openStarted, opened := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	cfg := readerConfig{Prefix: "/edge"}
	go func() {
		done <- serveReader(ctx, listener, cfg, preparedBackend{open: func() (*promapi.API, func(bool), error) {
			close(openStarted)
			select {
			case <-opened:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			return &promapi.API{}, func(bool) {}, nil
		}})
	}()
	<-openStarted
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	check := func(path string) (int, string, string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+listener.Addr().String()+path, nil)
		if err != nil {
			return 0, "", "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, "", "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), resp.Header.Get("Content-Type"), err
	}
	code, body, contentType, err := check("/edge/ready")
	if err != nil || code != 503 || body != "backend is starting\n" || contentType != "text/plain; charset=utf-8" {
		t.Fatalf("startup readiness = %d %q %q, %v", code, body, contentType, err)
	}
	close(opened)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		code, body, contentType, err = check("/edge/ready")
		if code == 200 || err != nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("reader never became ready")
		case <-ticker.C:
		}
	}
	if err != nil || code != 200 || body != "ready" || contentType != "text/plain" {
		t.Fatalf("ready = %d %q %q, %v", code, body, contentType, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("reader did not stop")
	}
}

func TestReadinessBackendLostAndRestored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var outcome atomic.Uint32
		var checks atomic.Int32
		outcome.Store(uint32(readinessOK))
		backend := readinessTestAPI(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			checks.Add(1)
			if r.Method != http.MethodGet || r.URL.Path != "/ready" {
				t.Errorf("unexpected backend request: %s %s", r.Method, r.URL.Path)
			}
			switch readinessStatus(outcome.Load()) {
			case readinessFailed:
				return nil, errors.New("backend address must stay private")
			case readinessTimedOut:
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}))
		ready := new(readiness)
		stop := ready.start(t.Context(), backend.BackendsReady, nil, backend)
		defer stop()
		synctest.Wait()
		checkReaderReady(t, ready, 200, "ready")
		outcome.Store(uint32(readinessFailed))
		time.Sleep(backendCheckInterval / 2)
		for range 3 {
			checkReaderReady(t, ready, 200, "ready")
		}
		if checks := checks.Load(); checks != 1 {
			t.Fatalf("health requests ran before refresh: %d", checks)
		}
		time.Sleep(backendCheckInterval / 2)
		synctest.Wait()
		checkReaderReady(t, ready, 503, "backend is unavailable\n")
		outcome.Store(uint32(readinessTimedOut))
		time.Sleep(backendCheckInterval + backendCheckTimeout)
		synctest.Wait()
		checkReaderReady(t, ready, 503, "backend check timed out\n")
		outcome.Store(uint32(readinessOK))
		time.Sleep(backendCheckInterval)
		synctest.Wait()
		checkReaderReady(t, ready, 200, "ready")
	})
}

func TestReadinessProbeFailureRecoveryAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 3 * time.Second
		var calls int
		firstProbe := make(chan struct{})
		backend := readinessTestAPI(t, localSelectTransport{
			selectRows: func(w http.ResponseWriter, r *http.Request) (*prom.SelectResponse, *prom.LimitError) {
				calls++
				payload, err := io.ReadAll(r.Body)
				if err != nil || !strings.Contains(string(payload), "example.team") || !strings.Contains(string(payload), "up") {
					t.Errorf("probe did not select the configured tenant and metric: %q, %v", payload, err)
				}
				w.Header().Set("Content-Type", r.Header.Get("Content-Type"))
				switch calls {
				case 1:
					select {
					case <-firstProbe:
					case <-r.Context().Done():
					}
					w.WriteHeader(http.StatusInternalServerError)
				case 3:
					<-r.Context().Done()
				}
				return &prom.SelectResponse{}, nil
			},
		})
		probes := []readinessProbeConfig{{"example.team", "up", time.Second, interval}}
		ready := &readiness{probes: make([]atomic.Uint32, len(probes))}
		checkReaderReady(t, ready, 503, "backend is starting\n")
		stop := ready.start(t.Context(), nil, probes, backend)
		defer stop()
		synctest.Wait()
		checkReaderReady(t, ready, 503, "readiness probe is pending\n")
		close(firstProbe)
		synctest.Wait()
		checkReaderReady(t, ready, 503, "readiness probe failed\n")
		time.Sleep(interval)
		synctest.Wait()
		checkReaderReady(t, ready, 200, "ready")
		time.Sleep(interval)
		synctest.Wait()
		checkReaderReady(t, ready, 200, "ready")
		time.Sleep(time.Second)
		synctest.Wait()
		checkReaderReady(t, ready, 503, "readiness probe timed out\n")
		time.Sleep(interval)
		synctest.Wait()
		checkReaderReady(t, ready, 200, "ready")
		stop()
		checkReaderReady(t, ready, 503, "reader is stopping\n")
	})
}

func readinessTestAPI(t *testing.T, transport http.RoundTripper) *promapi.API {
	t.Helper()
	api, err := promapi.NewWithBackendTransport("https://example.invalid", transport, []string{"example.team"}, 0,
		promapi.DiscoveryOptions{}, promapi.QueryLimits{}, promapi.FrontendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return api
}

func checkReaderReady(t *testing.T, ready *readiness, status int, body string) {
	t.Helper()
	rec := httptest.NewRecorder()
	ready.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != status || rec.Body.String() != body {
		t.Fatalf("readiness = %d %q, want %d %q", rec.Code, rec.Body, status, body)
	}
}
