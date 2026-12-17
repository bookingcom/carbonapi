package main

import (
	"net/http"
	"runtime"
	"runtime/debug"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/gorilla/handlers"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func readerHandler(api *promapi.API, cfg readerConfig, ready *readiness) http.Handler {
	mux := http.NewServeMux()
	prefix := cfg.Prefix
	if cfg.OperatorMetrics {
		registry := prometheus.NewRegistry()
		if api != nil {
			api.RegisterMetrics(registry)
		}
		mux.Handle("GET "+prefix+"/metrics", operatorMetrics(registry))
	}
	if api == nil {
		mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "backend is starting", http.StatusServiceUnavailable)
		})
	} else {
		api.RegisterQueries(mux, prefix)
		api.RegisterDiscovery(mux, prefix)
		api.RegisterControl(mux, prefix)
	}
	mux.Handle("GET "+prefix+"/ready", ready)
	return handlers.ProxyHeaders(mux)
}

// Report the running build independently of the compatibility identity.
func operatorMetrics(registry *prometheus.Registry) http.Handler {
	versions := prometheus.Labels{
		"version": BuildVersion, "go_version": runtime.Version(),
		"prometheus_version": "unknown", "go_carbon_version": "unknown",
	}
	dependencies := map[string]string{
		"github.com/prometheus/prometheus": "prometheus_version",
		"github.com/go-graphite/go-carbon": "go_carbon_version",
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			label, tracked := dependencies[dep.Path]
			if !tracked {
				continue
			}
			if dep.Replace != nil {
				dep = dep.Replace
			}
			if dep.Version != "" {
				versions[label] = dep.Version
			}
		}
	}
	info := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "promreader_build_info",
		Help:        "Build information for the reader and its linked dependencies.",
		ConstLabels: versions,
	})
	info.Set(1)
	registry.MustRegister(info, collectors.NewGoCollector())
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}
