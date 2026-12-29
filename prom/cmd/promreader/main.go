package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/carbon"
	"github.com/lomik/zapwriter"
)

var BuildVersion = "development"

func main() {
	config := flag.String("config", "", "Prometheus reader YAML configuration")
	backend := flag.String("inproc-backend", "", "Read-only go-carbon TOML configuration")
	version := flag.Bool("version", false, "Print version")
	flag.Parse()
	if *version {
		fmt.Println(BuildVersion)
		return
	}
	emptyBackendFlag := false
	flag.Visit(func(f *flag.Flag) {
		emptyBackendFlag = emptyBackendFlag || f.Name == "inproc-backend" && *backend == ""
	})
	if *config == "" || emptyBackendFlag {
		flag.Usage()
		os.Exit(2)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *config, *backend); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, config, backend string) error {
	cfg, err := loadConfig(config)
	if err != nil {
		return err
	}
	if err := validateRuntimeSettings(); err != nil {
		return err
	}
	prepared, err := prepareBackend(cfg, backend)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		if cfg.BackendMode == "http" {
			return errors.New("cannot listen for Prometheus requests")
		}
		return fmt.Errorf("listen for Prometheus requests: %w", err)
	}
	return serveReader(ctx, listener, cfg, prepared)
}

type preparedBackend struct {
	open         func() (*promapi.API, func(bool), error)
	historyReady func() error
}

func serveReader(ctx context.Context, listener net.Listener, cfg readerConfig, backend preparedBackend) error {
	defer listener.Close()
	ready := &readiness{
		probes: make([]atomic.Uint32, len(cfg.ReadinessProbes)), historyReady: backend.historyReady,
	}
	var handler atomic.Pointer[http.Handler]
	starting := readerHandler(nil, cfg, ready)
	handler.Store(&starting)
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			(*handler.Load()).ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	defer server.Close()
	errs := make(chan error, 1)
	go func() { errs <- server.Serve(listener) }()

	api, closeBackend, err := backend.open()
	if err != nil {
		return err
	}
	drained := true
	defer func() { closeBackend(drained) }()
	if ctx.Err() != nil {
		return nil
	}
	routes := readerHandler(api, cfg, ready)
	handler.Store(&routes)
	var backendReady func(context.Context) bool
	if cfg.BackendMode == "http" {
		backendReady = api.BackendsReady
	}
	stopChecks := ready.start(ctx, backendReady, cfg.ReadinessProbes, api)
	select {
	case err = <-errs:
	case <-ctx.Done():
	}
	stopChecks()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if stopErr := server.Shutdown(shutdown); stopErr != nil {
		// In-process handlers can still hold the inventory. Process exit
		// releases it if the frontend cannot drain within the timeout.
		drained = false
		return errors.Join(err, stopErr, server.Close())
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func prepareBackend(cfg readerConfig, backend string) (preparedBackend, error) {
	if cfg.BackendMode == "http" {
		if backend != "" {
			return preparedBackend{}, errors.New("backend_mode: http cannot be combined with -inproc-backend")
		}
		// Construct and validate the clients before binding. They first make
		// network requests during readiness checks.
		api, closeBackend, err := openHTTPBackends(cfg)
		if err != nil {
			return preparedBackend{}, err
		}
		return preparedBackend{open: func() (*promapi.API, func(bool), error) { return api, closeBackend, nil }}, nil
	}
	if backend == "" {
		return preparedBackend{}, errors.New("-inproc-backend is required unless backend_mode: http is configured")
	}

	app, err := sealedBackend(backend)
	if err != nil {
		return preparedBackend{}, err
	}
	return preparedBackend{
		open: func() (*promapi.API, func(bool), error) { return openInProcessBackend(cfg, app) },
		historyReady: func() error {
			return app.Carbonserver.PromHistoryReady()
		},
	}, nil
}

func openInProcessBackend(cfg readerConfig, app *carbon.App) (*promapi.API, func(bool), error) {
	if err := zapwriter.ApplyConfig(app.Config.Logging); err != nil {
		return nil, nil, err
	}
	if err := app.Start(); err != nil {
		return nil, nil, err
	}

	wire := &http.Transport{MaxIdleConnsPerHost: 10, IdleConnTimeout: 90 * time.Second}
	closeBackend := func(drained bool) {
		wire.CloseIdleConnections()
		if drained {
			app.Stop()
		}
	}
	storageURL := "http://" + app.Carbonserver.HTTPListener().Addr().String()
	transport := localSelectTransport{selectRows: app.Carbonserver.SelectInProcess, wire: wire}
	if history, ok := any(app.Carbonserver).(interface{ SupportsInProcessHistoryCounterRange(string) bool }); ok {
		transport.historyCounterRange = history.SupportsInProcessHistoryCounterRange
	}
	opts := cfg.Prometheus
	api, err := promapi.NewWithBackendTransport(storageURL, transport, opts.AllowedTenants, opts.SplitQueriesByInterval, opts.DiscoveryOptions, opts.QueryLimits, opts.FrontendOptions)
	if err != nil {
		closeBackend(true)
		return nil, nil, err
	}
	return api, closeBackend, nil
}

func openHTTPBackends(cfg readerConfig) (*promapi.API, func(bool), error) {
	clients := make([]*promapi.HTTPSBackendGroup, 0, len(cfg.BackendGroups))
	closeBackend := func(bool) {
		for _, client := range clients {
			client.CloseIdleConnections()
		}
	}
	var addresses []string
	groups := make([]promapi.BackendGroup, 0, len(cfg.BackendGroups))
	for i, entry := range cfg.BackendGroups {
		group, err := promapi.NewHTTPSBackendGroup(entry.Backends, entry.HTTPSBackendOptions)
		if err != nil {
			closeBackend(true)
			return nil, nil, fmt.Errorf("backend_groups entry %d: %w", i+1, err)
		}
		clients = append(clients, group)
		groups = append(groups, group)
		addresses = append(addresses, group.Backends()...)
	}
	opts := cfg.Prometheus
	api, err := promapi.NewWithFrontendOptions(addresses, opts.AllowedTenants, groups, opts.SplitQueriesByInterval, opts.DiscoveryOptions, opts.QueryLimits, opts.FrontendOptions)
	if err != nil {
		closeBackend(true)
		return nil, nil, err
	}
	return api, closeBackend, nil
}
