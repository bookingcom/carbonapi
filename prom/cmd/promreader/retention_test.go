package main

import (
	"testing"
	"time"
)

func TestReaderRetentionConfig(t *testing.T) {
	dir := t.TempDir()
	const config = "listen: '127.0.0.1:0'\nprometheus:\n  allowed_tenants: [example.team]\n"
	const option = "  compactor_blocks_retention_period_by_tenant:\n"
	cfg, err := loadConfig(writeConfig(t, dir, "reader.yaml", config+option+"    example.team: 72h\n    unlimited: 0s\n"))
	if err != nil {
		t.Fatal(err)
	}
	if periods := cfg.Prometheus.RetentionPeriods; len(periods) != 2 || periods["example.team"] != 72*time.Hour || periods["unlimited"] != 0 {
		t.Fatalf("unexpected retention periods %v", periods)
	}
	for _, entry := range []string{"    example.team: -1h\n", "    example.team: invalid\n", "    'a|b': 1h\n"} {
		if _, err := loadConfig(writeConfig(t, dir, "reader.yaml", config+option+entry)); err == nil {
			t.Errorf("accepted invalid retention configuration %q", entry)
		}
	}
}
