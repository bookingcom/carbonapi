# Prometheus API and sealed reader

`promreader` runs CarbonAPI's Prometheus HTTP frontend and a sealed go-carbon
reader in one process. It serves the Prometheus query, discovery and remote-read
routes. The `promapi` package can also be embedded with explicit HTTP upstream
groups. The repository's root `carbonapi` command serves Graphite.

## Build and run

From the checkout, use Go 1.26 or later and a C compiler:

```sh
cd prom
make vendor
make build
```

`make vendor` applies the compatibility patches to the pinned Prometheus
engine and go-carbon reader. The library uses the `slicelabels` build tag.
The `promreader` binary uses the `promreader` build tag and local Select adapters.

Copy the applicable files from [the examples](cmd/promreader/examples). Replace
`example.team` with the tenant in your inventory and gateway. Send that tenant
in `X-Scope-OrgID`. The examples bind the frontend to loopback. Put the
frontend behind a gateway that authenticates clients and sets the tenant header.

### Sealed store in one process

Use [sealed.yaml](cmd/promreader/examples/sealed.yaml) and
[sealed.toml](cmd/promreader/examples/sealed.toml). Set `prom-parts-path` to an
absolute directory containing the prepared sealed inventory. For example, use
go-carbon's `prom-blockimport` to prepare a local TSDB block and its index
images. The import lives under `prometheus/imported` in the same store root.

```sh
prom-blockimport import -tenant example.team -root /srv/metrics/sealed \
  -prepare-index-images -build-sparse-index /path/to/tsdb-block
```

For a sealed inventory stored as go-carbon objects, replace the local path
with `[v2.prom-parts-s3]` and the manifest SHA-256 pins.

```sh
GOMAXPROCS=12 GOGC=200 GOMEMLIMIT=2826MiB \
  ./promreader -config cmd/promreader/examples/sealed.yaml \
  -inproc-backend cmd/promreader/examples/sealed.toml
```

The example uses four Select workers, a 128 MiB decoded-block cache, a 32 MiB
postings cache and a 2,560 MiB resident-label cap. The profile returned exact
HTTP statuses and bodies for 520 archived direct-querier requests against a
26-part store. Its `0s` split keeps each range query whole.

### Mounted Mimir history on S3 in one process

Use [history-s3.yaml](cmd/promreader/examples/history-s3.yaml) and
[history-s3.toml](cmd/promreader/examples/history-s3.toml). Set the bucket,
region, prefix and tenant. The prefix is the directory containing the tenant's
`bucket-index.json.gz` and block directories. Use the AWS credential provider
chain with read access to that prefix. An AWS-compatible service can set
`endpoint` and enable `path-style` when required by that service. Give the
reader's service account write access to the absolute `cache-dir`. Use a
separate cache directory for each mount, with space for the configured caches.

```sh
GOMAXPROCS=40 GOGC=200 GOMEMLIMIT=7293MiB \
  ./promreader -config cmd/promreader/examples/history-s3.yaml \
  -inproc-backend cmd/promreader/examples/history-s3.toml
```

S3 owns the immutable TSDB blocks and bucket index. The reader's local cache can
be rebuilt from S3. With `sync-interval = "15m"` in the TOML example, a successful
refresh publishes a complete new view while existing requests finish on their
previous view. Align `max-index-age` and `deletion-delay` with the reference
Mimir deployment. Leave the missing-index scan fallback disabled for Mimir
parity. Allow at least the configured S3 startup timeout in your startup probe.
For query frontend parity, call `/prometheus/api/v1/query` or
`/prometheus/api/v1/query_range` with a `24h` split interval. For direct
querier parity, call `/api/v1/query` or `/api/v1/query_range` with a `0s`
split interval. Prepend the optional listener `prefix` to either route.
With `prefix: /prometheus`, the frontend is
`/prometheus/prometheus/api/v1/query`. The two routes can encode the same
instant-vector timestamp differently. For example, the frontend emits
`1797292928.5` and the direct route emits `1797292928.500`.

The example uses four Select workers, 16 sealed-cache shards where a sealed
inventory is also present, and admits 16 active queries with 48 queued. Per
history mount it budgets 128 MiB for index lookups and 512 MiB for RAM pages.
The header, disk page, and dense index section disk budgets are 1 GiB, 8 GiB,
and 96 GiB respectively. Size disk across all mounted tenants and allow for
cache metadata and temporary files. Keep the 512 MiB page cache and GOGC 200 as
the initial settings. A 384 MiB page cache and GOGC 150 lowered peak anonymous
memory in a 20-block replay from 1.96–1.97 GiB to 1.37–1.38 GiB with eight
clients, while peak total RSS remained 9.55–9.56 GiB. Measure query p99 and total
RSS with your workload before tightening these settings.

### Separate frontend with HTTPS backend groups

Use [https-groups.yaml](cmd/promreader/examples/https-groups.yaml) and
[https-backend.toml](cmd/promreader/examples/https-backend.toml). Serve the
same prepared inventory using a standalone go-carbon binary with the
Prometheus reader support, and terminate TLS in a proxy on the backend host.
Point the proxy at the example's loopback listener on port 8081. For example,
the following NGINX server forwards the backend protocol and readiness probe:

```nginx
server {
    listen 8443 ssl;
    server_name reader.example.net;
    ssl_certificate /etc/nginx/reader-cert.pem;
    ssl_certificate_key /etc/nginx/reader-key.pem;
    location / {
        proxy_pass http://127.0.0.1:8081;
    }
}
```

Replace the origin and certificate paths with your deployment's values, and
allow only reader frontends to reach this internal TLS listener. For the sealed
backend, use the same local inventory settings as in the one-process example:

```sh
GOMAXPROCS=12 GOGC=200 GOMEMLIMIT=2826MiB \
  go-carbon -config cmd/promreader/examples/https-backend.toml

GOMAXPROCS=40 GOGC=200 GOMEMLIMIT=793MiB \
  ./promreader -config cmd/promreader/examples/https-groups.yaml
```

The 793 MiB frontend setting and the 16-active/48-queued profile came from a
split-process history replay. For a standalone mounted-history backend, use the
history TOML with a fixed loopback port and size that process separately. The
measured split history profile used `GOMAXPROCS=40 GOGC=200 GOMEMLIMIT=6500MiB`
on the backend.

Each group lists the HTTPS origins that serve the go-carbon `/prom/v1/`
read protocol. Origin URLs cannot contain credentials, path prefixes, query
strings, or fragments. The frontend contacts only those origins and rejects
redirects. Each group uses TLS 1.2 or newer and verifies the server
certificate and hostname. Omit `ca_file` to use system trust roots. The
optional client certificate and key must be configured together. Relative
TLS file paths resolve from the reader configuration directory. The response
byte limit applies after HTTP decompression and defaults to 512 MiB per
backend response.

Within a group, list the origins serving that group. In HTTP mode, `GET /ready`
requires HTTP 200 from `/ready` on every configured origin. The reader uses the
configured TLS settings, checks every five seconds, and gives each check cycle
two seconds to complete.

Omitting `backend_mode` selects the composite. The `-inproc-backend` flag is
required for the composite and rejected in HTTP mode.

## Process and request limits

| Control | Effective setting |
| --- | --- |
| `GOMAXPROCS` | Positive integer. In HTTPS mode Go uses this value, or its runtime default when unset. In composite mode a positive TOML `[common] max-cpu` wins, including the inherited default of 1. Set `max-cpu = 0` to preserve the Go environment or default. |
| `GOGC` | Go's heap growth target as a non-negative percentage, or `off`. Unset uses Go's default of 100. Both halves of a composite share one collector. |
| `GOMEMLIMIT` | Positive bytes with an optional `B`, `KiB`, `MiB`, `GiB` or `TiB` suffix, or `off`. A nonempty value wins over go-carbon's existing memory budget in composite mode. With the variable unset, composite mode uses 70% of an explicit, nonzero `[common] memory-budget`. With neither set, it uses half of the smaller of host RAM and the cgroup limit when discoverable. HTTPS mode uses Go's default with the variable unset. |
| `prometheus.admission` | Frontend active and queued query limits. When admission is enabled and both capacity and queue are full, new evaluations are rejected. Select workers in the TOML govern storage-side work within an evaluation. |

Set `prometheus.compactor_blocks_retention_period_by_tenant` to the same
durations as the storage retention policy. The reader loads the map from its
YAML configuration at startup. An omitted tenant or a period of `0s` disables
the query cutoff for that tenant.

```yaml
prometheus:
  allowed_tenants: [example]
  compactor_blocks_retention_period_by_tenant:
    example: 720h
```

The `/prometheus/api/v1/` query routes evaluate a crossing range from the
cutoff and return an empty matrix for fully expired instant and range queries.
Remote read clamps crossing subqueries and passes fully expired subqueries
through to storage. Label names, label values and series discovery continue to
use the requested bounds.

The query frontend uses
`prometheus.enabled_promql_experimental_functions_by_tenant` for instant and
range queries. Copy each tenant's Mimir
`enabled_promql_experimental_functions` string into this map. Use a
comma-separated list of function names without spaces or `all`. Omit a tenant
or set an empty
string to disable experimental functions for that tenant. A federated query
requires permission from every tenant in the request.

```yaml
prometheus:
  allowed_tenants: [example, explorer]
  enabled_promql_experimental_functions_by_tenant:
    example: limitk,limit_ratio
    explorer: all
```

Size the Go soft limit against peak live heap under representative query
concurrency. The 2,826 MiB profile came from the sum of two measured process
budgets, 2,033 MiB for storage and 793 MiB for the frontend, each sized at roughly
1.25 times its measured peak live heap. The same combined budget also passed a
mounted-history qualification with eight CPUs. The larger history profile
above used 7,293 MiB and 40 CPUs during history replay. Tightening the limit
can drive GC CPU and increase query latency.

A service manager or cgroup can impose a hard memory cap. Leave measured
headroom above the Go soft limit for mappings, native allocations, and the
filesystem cache charged to the cgroup. Set a CPU quota separately if a hard
CPU limit is required. With `operator_metrics: true`, check the effective
settings under `go_sched_gomaxprocs_threads`, `go_gc_gogc_percent`, and
`go_gc_gomemlimit_bytes` on the frontend's `/metrics` endpoint after startup.
Configuration and malformed limits fail before the frontend binds. Opening
the store and checking HTTPS backend availability happen during startup.

### Readiness

`GET /ready` returns HTTP 200 with the exact body `ready` when all readiness
checks pass. It returns HTTP 503 with a short plain-text reason during startup,
after a failed check, and during shutdown. The status codes and success body
match Mimir 3.0.1. The failure body describes the reader's backend or probe
state. The optional listener `prefix` also applies to `/ready`.

```sh
curl -fsS http://127.0.0.1:8080/ready
curl -fsS --get -H 'X-Scope-OrgID: example.team' \
  --data-urlencode 'query=up' http://127.0.0.1:8080/prometheus/api/v1/query
```

In composite mode, the startup check completes when the backend has opened
the configured sealed inventory and all history mounts and started its
loopback listener. Configure a tenant probe to keep checking the query path
after startup. A `readiness_probe` entry runs an instant PromQL query as the
configured tenant with the reader's normal query engine and limits.

```yaml
readiness_probe:
  tenant: TENANT_ID
  query: 'up{job="metrics-ingestion"}'
  timeout: 2s
  interval: 30s
```

Use a metric served by the configured tenant's storage. A successful empty
response counts as a successful query. `readiness_probe` also accepts a list
with one entry per tenant from `prometheus.allowed_tenants`. Every configured
probe must pass. Timeout and interval default to 2s and 30s, respectively, and
the timeout cannot exceed the interval. The reader caches the last result of
each background check. Regular queries remain available when a probe fails.

For a Mimir frontend route profile, set these options in the same file.

```yaml
operator_metrics: true
prometheus:
  frontend_only_control: true
  cardinality_analysis_enabled: true
  build_info:
    application: Grafana Mimir
    version: '3.0.1'
    revision: ded396d5
    branch: HEAD
    go_version: go1.25.4
    features:
      ruler_config_api: 'true'
      alertmanager_config_api: 'true'
      query_sharding: 'false'
      federated_rules: 'false'
```

With `frontend_only_control`, clients use
`/prometheus/api/v1/format_query` and `/prometheus/api/v1/cardinality/*`.
Their bare `/api/v1/` aliases return 404. Both series mounts return the
reference unsupported-operation error for an authorized `DELETE` request.
The public build-info response uses the configured identity and feature strings from the reference deployment.
When `operator_metrics` is enabled, `GET /metrics` reports the running reader,
Go toolchain, Prometheus module and go-carbon module in
`promreader_build_info`. Keep that endpoint on the operator-facing gateway
allowlist. The optional listener path prefix also applies to `/metrics`.

| Metric | Labels | Records |
| --- | --- | --- |
| `promreader_http_request_duration_seconds` | `route`, `status_code` | One observation per completed public API response, including queueing, evaluation and encoding. Both API mounts share route names. The classic buckets include 2.5 seconds. |
| `promreader_admission_queue_wait_seconds` | `outcome` | Time spent waiting after enqueue, with outcomes `admitted`, `canceled` and `timeout`. |
| `promreader_backend_select_attempts_total` | `backend_kind`, `outcome` | One count per Select operation, including fallback attempts. Backend kinds are `http` and `in_process`. Outcomes are `success`, `error`, `canceled` and `declined` (the backend could not confirm a requested capability). |


Strict `promreader` keeps up to 1,024 parsed expressions with an 8 MiB
estimated memory budget. Each evaluation gets its own tree. To override
the budget, set both `prometheus.parse_cache.max_entries` and
`prometheus.parse_cache.max_bytes`. Set both to zero to disable reuse.

Set `prometheus.max_samples_per_query` to zero to disable the evaluator
sample ceiling. Omit it for a ceiling of 50 million samples, or set a
positive integer to choose a ceiling. This setting applies to Prometheus
evaluation, including fallback from `engine: strict`. Strict evaluation
uses `prometheus.max_estimated_memory_consumption_per_query` in bytes
instead. Its default of zero disables the estimated memory ceiling.

Sample Select, range pushdown and XOR chunk reads can return rows directly to
the query engine. The frontend receives the evaluated grid, contributor runs
and source counts from the sealed listener before applying its query limits.
Label discovery and other requests that require wire handling use the
loopback backend. On SIGTERM or interrupt, the frontend drains its HTTP
server before stopping the inventory.
