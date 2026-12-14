package promapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestReadinessRequiresAllHTTPSBackends(t *testing.T) {
	var secondStatus atomic.Int32
	secondStatus.Store(http.StatusOK)
	first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/ready" || r.Header.Get(TenantHeader) != "" {
			t.Errorf("unexpected health request: %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(first.Close)
	second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ready" {
			t.Errorf("followed readiness redirect: %s", r.URL.Path)
		}
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(int(secondStatus.Load()))
	}))
	t.Cleanup(second.Close)
	group := newTestHTTPSGroup(t, []string{first.URL, second.URL}, HTTPSBackendOptions{CAFile: backendTestCA(t, first)})
	api, err := New(group.Backends(), []string{"demo"}, []BackendGroup{group})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, status := range []int{200, 503, 307, 200} {
		secondStatus.Store(int32(status))
		if got := api.BackendsReady(ctx); got != (status == http.StatusOK) {
			t.Errorf("readiness with second status %d = %t", status, got)
		}
	}
}

func TestReadinessProbeUsesTenantWithoutWaitingForForegroundAdmission(t *testing.T) {
	api, err := NewWithFrontendOptions(nil, []string{"demo"}, nil, 0,
		DiscoveryOptions{}, QueryLimits{}, FrontendOptions{
			Admission: AdmissionOptions{MaxConcurrentQueries: 1, MaxQueuedQueries: 1},
		})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	release, err := api.admission.acquire(ctx, "demo")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if !api.ProbeQuery(ctx, "demo", "vector(1)") {
		t.Fatal("probe did not complete with the foreground slot occupied")
	}
	if api.ProbeQuery(ctx, "other", "vector(1)") {
		t.Fatal("probe ignored tenant authorization")
	}
}
