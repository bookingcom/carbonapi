package carbonapi

import (
	"net/http"
	"net/http/pprof"
	"strings"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"github.com/bookingcom/carbonapi/pkg/handlerlog"
	"go.uber.org/zap"

	"github.com/bookingcom/carbonapi/pkg/util"
	"github.com/gorilla/handlers"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	muxtrace "go.opentelemetry.io/contrib/instrumentation/github.com/gorilla/mux/otelmux"
)

func initHandlersInternal(app *App, logger *zap.Logger) http.Handler {
	r := mux.NewRouter()

	r.HandleFunc("/block-headers", handlerlog.WithLogger(app.blockHeaders, logger))
	r.HandleFunc("/unblock-headers", handlerlog.WithLogger(app.unblockHeaders, logger))

	r.Handle("/metrics", promhttp.Handler())

	r.HandleFunc("/debug/pprof", pprof.Index)
	r.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	r.HandleFunc("/debug/pprof/profile", pprof.Profile)
	r.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	r.HandleFunc("/debug/pprof/trace", pprof.Trace)
	// Named profiles: heap, allocs, goroutine, block, mutex, threadcreate.
	r.PathPrefix("/debug/pprof/").HandlerFunc(pprof.Index)

	return removeTrailingSlash(r)
}

func initHandlers(app *App, lg *zap.Logger) http.Handler {
	r := mux.NewRouter()

	r.Use(util.CompressHandler)
	r.Use(handlers.CORS(corsOptions(app.config.CORS)...))
	r.Use(handlers.ProxyHeaders)
	r.Use(util.UUIDHandler)
	r.Use(muxtrace.Middleware("carbonapi"))

	r.HandleFunc("/render", app.validateRequest(app.renderHandler, "render", lg))
	r.HandleFunc("/metrics/find", app.validateRequest(app.findHandler, "find", lg))
	r.HandleFunc("/metrics/expand", app.validateRequest(app.expandHandler, "expand", lg))
	r.HandleFunc("/info", app.validateRequest(app.infoHandler, "info", lg))
	r.HandleFunc("/lb_check", handlerlog.WithLogger(app.lbcheckHandler, lg))
	r.HandleFunc("/version", handlerlog.WithLogger(app.versionHandler, lg))
	r.HandleFunc("/functions", handlerlog.WithLogger(app.functionsHandler, lg))
	r.HandleFunc("/tags/autoComplete/tags", handlerlog.WithLogger(app.tagsHandler, lg))
	r.HandleFunc("/", handlerlog.WithLogger(app.usageHandler, lg))

	r.NotFoundHandler = handlerlog.WithLogger(app.usageHandler, lg)

	return removeTrailingSlash(r)
}

func corsOptions(c cfg.CORSConfig) []handlers.CORSOption {
	var opts []handlers.CORSOption
	if len(c.AllowedHeaders) > 0 {
		opts = append(opts, handlers.AllowedHeaders(c.AllowedHeaders))
	}
	if len(c.AllowedMethods) > 0 {
		opts = append(opts, handlers.AllowedMethods(c.AllowedMethods))
	}
	if len(c.AllowedOrigins) > 0 {
		opts = append(opts, handlers.AllowedOrigins(c.AllowedOrigins))
	}
	if len(c.ExposedHeaders) > 0 {
		opts = append(opts, handlers.ExposedHeaders(c.ExposedHeaders))
	}
	if c.MaxAge > 0 {
		opts = append(opts, handlers.MaxAge(c.MaxAge))
	}
	if c.OptionStatusCode > 0 {
		opts = append(opts, handlers.OptionStatusCode(c.OptionStatusCode))
	}
	if c.IgnoreOptions {
		opts = append(opts, handlers.IgnoreOptions())
	}
	if c.AllowCredentials {
		opts = append(opts, handlers.AllowCredentials())
	}
	return opts
}

func removeTrailingSlash(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			r.URL.Path = strings.TrimSuffix(r.URL.Path, "/")
		}
		next.ServeHTTP(w, r)
	})
}
