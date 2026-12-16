# Release smoke fixtures

The samples are artificial. The history bucket covers two hours from
2024-01-01 00:00 UTC. The native inventory covers the next 30 minutes. Counters
include a reset, gauges include source-specific instances, and the classic
histogram has three buckets plus count and sum.

[fixture.go](fixture.go) writes the TSDB index and chunks with vendored
Prometheus packages. The smoke generates the history tenant bucket and both
windows' oracle series in temporary state. It copies the committed native
inventory into that same state before starting the reader.

To regenerate the native inventory, build `./tool/prom-blockimport` from the
go-carbon revision in [prom/go.mod](../../../../go.mod). Run from the CarbonAPI
`prom` directory after `GOWORK=off make vendor`, with a fresh output directory
under the system's temporary directory.

```sh
work=$(mktemp -d "${TMPDIR:-/tmp}/promreader-fixture.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
source=$(GOWORK=off go run -mod=vendor ./cmd/promreader/testdata/release/generate "$work/tsdb")
/path/to/prom-blockimport import -tenant release-smoke -root "$work/native" \
  -batch-series 1048576 -part-bytes 805306368 "$source"
rm "$work/native/prometheus/imported/$(basename "$source")/.import.json"
```

Replace the committed `native/prometheus` tree with the generated
`"$work/native/prometheus"` tree. It contains one sealed part plus its manifest
and index. Run `make prom-release-smoke` to check the replacement.
