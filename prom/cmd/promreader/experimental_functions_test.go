package main

import "testing"

func TestReaderExperimentalFunctionsConfig(t *testing.T) {
	dir := t.TempDir()
	const config = "listen: '127.0.0.1:0'\nprometheus:\n  allowed_tenants: [example.team]\n"
	const option = "  enabled_promql_experimental_functions_by_tenant:\n"
	cfg, err := loadConfig(writeConfig(t, dir, "reader.yaml", config+option+"    example.team: limitk,info\n    other: all\n"))
	if err != nil {
		t.Fatal(err)
	}
	if allowed := cfg.Prometheus.ExperimentalFunctions; len(allowed) != 2 || allowed["example.team"] != "limitk,info" || allowed["other"] != "all" {
		t.Fatalf("unexpected experimental function settings %v", allowed)
	}
	for _, entry := range []string{"    example.team: [limitk, info]\n", "    'a|b': all\n"} {
		if _, err := loadConfig(writeConfig(t, dir, "reader.yaml", config+option+entry)); err == nil {
			t.Errorf("accepted invalid experimental function configuration %q", entry)
		}
	}
}
