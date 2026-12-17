package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi"
)

const (
	backendCheckInterval = 5 * time.Second
	backendCheckTimeout  = 2 * time.Second
	defaultProbeInterval = 30 * time.Second
	defaultProbeTimeout  = 2 * time.Second
)

type readinessProbeConfig struct {
	Tenant   string
	Query    string
	Timeout  time.Duration
	Interval time.Duration
}

// Accept a single probe mapping or a sequence of mappings.
func decodeReadinessProbes(from, to reflect.Type, data any) (any, error) {
	if to == reflect.TypeFor[[]readinessProbeConfig]() && from.Kind() == reflect.Map {
		return []any{data}, nil
	}
	return data, nil
}

func validateReadinessProbes(probes []readinessProbeConfig, tenants []string) error {
	seen := make(map[string]bool, len(probes))
	for i := range probes {
		probe := &probes[i]
		if !slices.Contains(tenants, probe.Tenant) {
			return errors.New("readiness_probe tenant must be in prometheus.allowed_tenants")
		}
		if seen[probe.Tenant] {
			return errors.New("readiness_probe must list each tenant at most once")
		}
		seen[probe.Tenant] = true
		if strings.TrimSpace(probe.Query) == "" {
			return errors.New("readiness_probe query is required")
		}
		if probe.Timeout == 0 {
			probe.Timeout = defaultProbeTimeout
		}
		if probe.Interval == 0 {
			probe.Interval = defaultProbeInterval
		}
		if probe.Timeout < 0 || probe.Interval < probe.Timeout {
			return errors.New("readiness_probe requires a positive timeout no greater than the interval")
		}
	}
	return nil
}

type readinessStatus uint32

const (
	readinessPending readinessStatus = iota
	readinessOK
	readinessFailed
	readinessTimedOut
)

type readiness struct {
	historyReady func() error
	backend      atomic.Uint32
	probes       []atomic.Uint32
	stopping     atomic.Bool
}

func (r *readiness) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	if r.stopping.Load() {
		http.Error(w, "reader is stopping", http.StatusServiceUnavailable)
		return
	}
	switch readinessStatus(r.backend.Load()) {
	case readinessPending:
		http.Error(w, "backend is starting", http.StatusServiceUnavailable)
		return
	case readinessFailed:
		http.Error(w, "backend is unavailable", http.StatusServiceUnavailable)
		return
	case readinessTimedOut:
		http.Error(w, "backend check timed out", http.StatusServiceUnavailable)
		return
	}
	if r.historyReady != nil {
		if err := r.historyReady(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
	}
	for i := range r.probes {
		switch readinessStatus(r.probes[i].Load()) {
		case readinessPending:
			http.Error(w, "readiness probe is pending", http.StatusServiceUnavailable)
			return
		case readinessFailed:
			http.Error(w, "readiness probe failed", http.StatusServiceUnavailable)
			return
		case readinessTimedOut:
			http.Error(w, "readiness probe timed out", http.StatusServiceUnavailable)
			return
		}
	}
	w.Header().Set("Content-Type", "text/plain")
	_, _ = io.WriteString(w, "ready")
}

// start runs health checks outside request handling and returns a function
// that stops them and waits for any in-flight use of the backend to finish.
func (r *readiness) start(ctx context.Context, backendReady func(context.Context) bool, probes []readinessProbeConfig, api *promapi.API) func() {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	if backendReady == nil {
		// The in-process Start call completed. The history check separately
		// verifies that each tenant has published its first generation.
		r.backend.Store(uint32(readinessOK))
	} else {
		workers.Go(func() {
			pollReadiness(ctx, backendCheckInterval, backendCheckTimeout, backendReady, &r.backend)
		})
	}

	// Serialize configured probes independently of the user's query queue.
	probeSlot := make(chan struct{}, 1)
	for i, probe := range probes {
		workers.Go(func() {
			check := func(ctx context.Context) bool {
				select {
				case probeSlot <- struct{}{}:
					defer func() { <-probeSlot }()
					return ctx.Err() == nil && api.ProbeQuery(ctx, probe.Tenant, probe.Query)
				case <-ctx.Done():
					return false
				}
			}
			pollReadiness(ctx, probe.Interval, probe.Timeout, check, &r.probes[i])
		})
	}
	return func() {
		r.stopping.Store(true)
		cancel()
		workers.Wait()
	}
}

func pollReadiness(ctx context.Context, interval, timeout time.Duration, check func(context.Context) bool, result *atomic.Uint32) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		attempt, cancel := context.WithTimeout(ctx, timeout)
		ok := check(attempt)
		cause := attempt.Err()
		cancel()
		if ctx.Err() != nil {
			return
		}
		status := readinessFailed
		if errors.Is(cause, context.DeadlineExceeded) {
			status = readinessTimedOut
		} else if ok {
			status = readinessOK
		}
		result.Store(uint32(status))
		timer.Reset(interval)
	}
}
