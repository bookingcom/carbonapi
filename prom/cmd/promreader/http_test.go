package main

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/bookingcom/carbonapi/prom/promapi"
)

func TestOperatorBuildMetrics(t *testing.T) {
	const prefix = "/edge"
	cfgFile := writeConfig(t, t.TempDir(), "reader.yaml", `
listen: '127.0.0.1:0'
prefix: /edge
operator_metrics: true
prometheus:
  allowed_tenants: [example.team]
  build_info:
    version: 'compat-version'
`)
	cfg, err := loadConfig(cfgFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		config     readerConfig
		status     int
		contains   string
	}{
		{"default disabled", "/metrics", readerConfig{}, http.StatusNotFound, "404 page not found"},
		{"prefixed metrics", prefix + "/metrics", cfg, http.StatusOK, "promreader_build_info{"},
		{"unprefixed metrics", "/metrics", cfg, http.StatusNotFound, "404 page not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			readerHandler(&promapi.API{}, tc.config, new(readiness)).ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			body := w.Body.String()
			if w.Code != tc.status || !strings.Contains(body, tc.contains) {
				t.Fatalf("got %d %q, want %d containing %q", w.Code, body, tc.status, tc.contains)
			}
			if tc.status != http.StatusOK {
				return
			}
			if !strings.Contains(body, `go_version="`+runtime.Version()+`"`) ||
				!strings.Contains(body, `version="`+BuildVersion+`"`) || strings.Contains(body, "compat-version") {
				t.Fatalf("unexpected operator identity: %s", body)
			}
			for _, name := range []string{"go_gc_gogc_percent", "go_gc_gomemlimit_bytes", "go_sched_gomaxprocs_threads"} {
				if !strings.Contains(body, "\n"+name+" ") {
					t.Errorf("missing runtime metric %s", name)
				}
			}
		})
	}
}
