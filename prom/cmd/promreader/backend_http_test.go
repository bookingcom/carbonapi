package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestHTTPBackendConfig(t *testing.T) {
	const common = "listen: '127.0.0.1:0'\nprometheus:\n  allowed_tenants: [example.team]\n"
	const group = "backend_groups:\n  - backends: ['https://example.invalid']\n"
	const mode = "backend_mode: http\n"
	dir := t.TempDir()
	for _, tc := range []struct {
		name, config, inproc, want string
	}{
		{"missing in-process flag", common, "", "-inproc-backend is required"},
		{"external mode and in-process flag", common + mode + group, "secret-file", "cannot be combined"},
		{"groups without external mode", common + group, "", "requires backend_mode"},
		{"external mode without groups", common + mode, "", "requires at least one backend group"},
		{"bad mode", common + "backend_mode: secret-mode\n", "", "backend_mode must be"},
		{"bad YAML value", common + "backend_mode: {secret: secret-value}\n", "", "invalid reader config"},
		{"bad YAML key", common + "secret-key: invalid\n", "", "unknown fields"},
		{"bad YAML syntax", common + mode + "backend_groups: [secret: invalid\n", "", "invalid reader YAML"},
		{"bad group field", common + mode + group + "    secret-key: secret-value\n", "", "unknown fields"},
		{"empty group", common + mode + "backend_groups: [{}]\n", "", "must list at least one HTTPS origin"},
		{"bad client certificate", common + mode + group + "    cert_file: secret-cert\n", "", "must be set together"},
		{"bad address", common + mode + strings.Replace(group, "example.invalid", "user:secret@example.invalid", 1), "", "backend must be an HTTPS origin"},
		{"duplicate groups", common + mode + group + "  - backends: ['https://EXAMPLE.INVALID:443/']\n", "", "matches multiple upstream groups"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := writeConfig(t, dir, "reader.yaml", tc.config)
			err := run(t.Context(), file, tc.inproc)
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "secret") {
				t.Fatalf("unexpected startup error: %v", err)
			}
		})
	}
}

func TestHTTPBackendConfigOpensMultipleGroups(t *testing.T) {
	const header = "listen: '127.0.0.1:0'\nbackend_mode: http\nprometheus:\n  allowed_tenants: [example.team]\n"
	dir := t.TempDir()
	addresses := []string{"https://one.invalid", "https://two.invalid"}
	filename := writeConfig(t, dir, "reader.yaml", header+
		fmt.Sprintf("backend_groups:\n  - backends: [%q]\n    max_response_bytes: 4096\n  - backends: [%q]\n", addresses[0], addresses[1]))
	cfg, err := loadConfig(filename)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.BackendGroups) != 2 || cfg.BackendGroups[0].MaxResponseBytes != 4096 {
		t.Fatalf("unexpected backend groups: %+v", cfg.BackendGroups)
	}
	_, closeBackend, err := openHTTPBackends(cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeBackend(true)
}
