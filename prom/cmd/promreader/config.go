package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bookingcom/carbonapi/prom/promapi"
	"github.com/go-graphite/go-carbon/carbon"
	"github.com/go-viper/mapstructure/v2"
	"go.yaml.in/yaml/v3"
)

type backendGroupConfig struct {
	Backends                    []string `mapstructure:"backends"`
	promapi.HTTPSBackendOptions `mapstructure:",squash"`
}

type sampleLimit int

func (l *sampleLimit) UnmarshalMapstructure(value any) error {
	n, ok := value.(int)
	if !ok {
		return errors.New("max_samples_per_query must be an integer")
	}
	*l = sampleLimit(n)
	return nil
}

type readerConfig struct {
	Listen          string
	Prefix          string
	BackendMode     string                 `mapstructure:"backend_mode"`
	BackendGroups   []backendGroupConfig   `mapstructure:"backend_groups"`
	ReadinessProbes []readinessProbeConfig `mapstructure:"readiness_probe"`
	OperatorMetrics bool                   `mapstructure:"operator_metrics"`
	Prometheus      struct {
		AllowedTenants           []string      `mapstructure:"allowed_tenants"`
		SplitQueriesByInterval   time.Duration `mapstructure:"split_queries_by_interval"`
		SampleLimit              *sampleLimit  `mapstructure:"max_samples_per_query"`
		promapi.DiscoveryOptions `mapstructure:",squash"`
		promapi.QueryLimits      `mapstructure:",squash"`
		promapi.FrontendOptions  `mapstructure:",squash"`
	}
}

func loadConfig(filename string) (readerConfig, error) {
	var cfg readerConfig
	file, err := os.Open(filename)
	if err != nil {
		return cfg, errors.New("cannot open reader config")
	}
	defer file.Close()

	input := yaml.NewDecoder(file)
	var values map[string]any
	if err := input.Decode(&values); err != nil {
		return cfg, errors.New("invalid reader YAML")
	}
	if err := input.Decode(new(any)); err != io.EOF {
		return cfg, errors.New("reader config requires a single YAML document")
	}
	var metadata mapstructure.Metadata
	decoder, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		Result:     &cfg,
		Metadata:   &metadata,
		DecodeHook: mapstructure.ComposeDecodeHookFunc(decodeReadinessProbes, mapstructure.StringToTimeDurationHookFunc()),
	})
	if err != nil {
		return cfg, err
	}
	if err := decoder.Decode(values); err != nil {
		return cfg, errors.New("invalid reader config fields")
	}

	if len(metadata.Unused) != 0 {
		return cfg, errors.New("unknown fields in reader config")
	}
	switch cfg.BackendMode {
	case "":
		if cfg.BackendGroups != nil {
			return cfg, errors.New("backend_groups requires backend_mode: http")
		}
	case "http":
		if len(cfg.BackendGroups) == 0 {
			return cfg, errors.New("backend_mode: http requires at least one backend group")
		}
		for i := range cfg.BackendGroups {
			group := &cfg.BackendGroups[i]
			group.CAFile = configRelativePath(filename, group.CAFile)
			group.CertFile = configRelativePath(filename, group.CertFile)
			group.KeyFile = configRelativePath(filename, group.KeyFile)
		}
	default:
		return cfg, errors.New("backend_mode must be http or omitted")
	}
	if cfg.Listen == "" {
		return cfg, errors.New("listen is required")
	}
	if _, port, err := net.SplitHostPort(cfg.Listen); err != nil || port == "" {
		return cfg, errors.New("listen must be a TCP host:port address")
	} else if _, err := net.LookupPort("tcp", port); err != nil {
		return cfg, errors.New("listen must specify a valid TCP port")
	}
	if p := cfg.Prefix; p != "" && (p == "/" || p[0] != '/' || path.Clean(p) != p || strings.ContainsAny(p, "{}% \t\r\n")) {
		return cfg, errors.New("prefix must be a clean absolute path without a trailing slash")
	}
	p := &cfg.Prometheus
	if p.SampleLimit != nil {
		p.MaxSamples = int(*p.SampleLimit)
		p.DisableSampleLimit = p.MaxSamples == 0
	}
	if p.Engine == "strict" && slices.Contains(metadata.Unset, "Prometheus.parse_cache") {
		p.ParseCache = promapi.ParseCacheOptions{MaxEntries: 1024, MaxBytes: 8 << 20}
	}
	if p.SplitQueriesByInterval < 0 || p.SplitQueriesByInterval%time.Millisecond != 0 {
		return cfg, errors.New("prometheus.split_queries_by_interval must be zero or a positive whole number of milliseconds")
	}
	if err := p.Admission.Validate(); err != nil {
		return cfg, err
	}
	if err := errors.Join(p.DiscoveryOptions.Validate(), p.QueryLimits.Validate(), p.FrontendOptions.Validate()); err != nil {
		if cfg.BackendMode == "http" {
			return cfg, errors.New("invalid prometheus reader options")
		}
		return cfg, err
	}
	err = promapi.ValidateAllowedTenants(p.AllowedTenants)
	if err != nil && cfg.BackendMode == "http" && len(p.AllowedTenants) != 0 {
		return cfg, errors.New("invalid tenant ID in prometheus.allowed_tenants")
	}
	if err != nil {
		return cfg, err
	}
	return cfg, validateReadinessProbes(cfg.ReadinessProbes, p.AllowedTenants)
}

func validateRuntimeSettings() error {
	if value := os.Getenv("GOMAXPROCS"); value != "" {
		if n, err := strconv.ParseInt(value, 10, 32); err != nil || n <= 0 {
			return errors.New("GOMAXPROCS must be a positive integer")
		}
	}
	if value := os.Getenv("GOGC"); value != "" && value != "off" {
		if n, err := strconv.ParseInt(value, 10, 32); err != nil || n < 0 {
			return errors.New("GOGC must be a non-negative integer or off")
		}
	}
	// Go rejects malformed GOMEMLIMIT at runtime initialization. Reject zero
	// here without duplicating the runtime's parser.
	if debug.SetMemoryLimit(-1) == 0 {
		return errors.New("GOMEMLIMIT must be positive or off")
	}
	return nil
}

func configRelativePath(config, file string) string {
	if file == "" || filepath.IsAbs(file) {
		return file
	}
	return filepath.Join(filepath.Dir(config), file)
}

func sealedBackend(filename string) (*carbon.App, error) {
	app := carbon.New(filename)
	if err := app.ParseConfig(); err != nil {
		return nil, fmt.Errorf("load sealed backend: %w", err)
	}
	v2 := app.Config.V2
	if v2 == nil || !v2.Enabled || !v2.PromReadOnly {
		return nil, errors.New("backend requires explicit v2 read-only mode with enabled and prom-read-only set")
	}
	if app.Config.Common.MaxCPU < 0 {
		return nil, errors.New("common.max-cpu must be non-negative (zero preserves Go's GOMAXPROCS)")
	}
	addr, err := netip.ParseAddrPort(app.Config.Carbonserver.Listen)
	if err != nil || !addr.Addr().IsLoopback() {
		return nil, fmt.Errorf("carbonserver listen address must be loopback: %q", app.Config.Carbonserver.Listen)
	}
	return app, nil
}
