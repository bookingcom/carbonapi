# Prometheus API and sealed reader

`promreader` runs CarbonAPI's Prometheus HTTP frontend and a sealed go-carbon
reader in one process. It serves the Prometheus query, discovery and remote-read
routes. The `promapi` package can also be embedded with explicit HTTP upstream
groups. The repository's root `carbonapi` command serves Graphite.

Build from the checkout with Go 1.26 or later:

```sh
cd prom
make vendor
make build
make test
./promreader -config reader.yaml -inproc-backend sealed.toml
```

The module pins the Prometheus engine and sealed go-carbon reader. `make vendor`
applies the ordered compatibility patches before building or testing. The
API library tests use the `slicelabels` tag. The sealed reader uses the
`promreader` tag and local Select adapters.

```yaml
listen: '127.0.0.1:8080'
prometheus:
  allowed_tenants: [example.team]
  engine: strict
  query_timeout: 45s
  split_queries_by_interval: 0s
```

Set `engine` and `split_queries_by_interval` to the same values as the HTTP
frontend when switching transports. The example uses strict Mimir compatibility
with whole-query evaluation for direct querier requests. Match the frontend
split interval when the client-facing reference is a Mimir query frontend.
Compatibility covers the query and discovery routes and their response envelopes
for supported queries, plus Prometheus remote read. The composite serves a sealed,
read-only inventory.

To run the same frontend separately from its readers, start it with
`promreader -config reader.yaml` and configure HTTPS backend groups in
`reader.yaml`:

```yaml
listen: '127.0.0.1:8080'
backend_mode: http
backend_groups:
  - backends: ['https://reader.example.net:8443']
    ca_file: reader-ca.pem
    cert_file: frontend-cert.pem
    key_file: frontend-key.pem
    max_response_bytes: 536870912
prometheus:
  allowed_tenants: [example.team]
  engine: strict
  split_queries_by_interval: 0s
```

Each group lists the HTTPS origins that serve the go-carbon `/prom/v1/`
read protocol. Origin URLs cannot contain credentials, path prefixes, query
strings, or fragments. The frontend contacts only those origins and rejects
redirects. Each group uses TLS 1.2 or newer and verifies the server
certificate and hostname. Omit `ca_file` to use system trust roots. The
optional client certificate and key must be configured together. Relative
TLS file paths resolve from the reader configuration directory. The response
byte limit applies after HTTP decompression and defaults to 512 MiB per
backend response.

Configure the frontend listener behind a gateway that authenticates clients
and sets `X-Scope-OrgID`. The frontend checks that tenant against
`allowed_tenants` before issuing reads. In HTTP mode, `GET /ready` requires
HTTP 200 from `/ready` on every configured backend origin. The reader uses
the configured TLS settings, checks every five seconds, and gives each check
cycle two seconds to complete.
Omitting `backend_mode` selects the composite. The `-inproc-backend` flag is
required for the composite and rejected in HTTP mode.

### Readiness

`GET /ready` returns HTTP 200 with the exact body `ready` when all readiness
checks pass. It returns HTTP 503 with a short plain-text reason during startup,
on check failure, and during shutdown. The status codes and success body
match Mimir 3.0.1. The failure body describes the reader's backend or probe
state. The optional listener `prefix` also applies to `/ready`.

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

Strict `promreader` keeps up to 1,024 parsed expressions with an 8 MiB
estimated memory budget. Each evaluation gets its own tree. To override
the budget, set both `prometheus.parse_cache.max_entries` and
`prometheus.parse_cache.max_bytes`. Set both to zero to disable reuse.

The public client sends `X-Scope-OrgID: example.team`. The optional `prefix`
applies to the Prometheus routes and to `GET /ready`. During backend startup,
the listener reports HTTP 503. It serves Prometheus routes after the backend
has opened the inventory and history mounts.

Use go-carbon's read-only TOML configuration. For a local inventory:

```toml
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"

[v2]
enabled = true
prom-read-only = true
prom-parts-path = "/srv/metrics/sealed"
```

For an S3 inventory, omit `prom-parts-path` and configure the public go-carbon
`[v2.prom-parts-s3]` settings and manifest SHA-256 pins. The reader needs access
to the manifest and referenced objects. The backend listener must be on
loopback. An ephemeral port avoids reserving a fixed backend port.

Sample Select, range pushdown and XOR chunk reads can return rows directly to
the query engine. The frontend receives the evaluated grid, contributor runs
and source counts from the sealed listener before applying its query limits.
Label discovery and other requests that require wire handling use the
loopback backend. On SIGTERM or interrupt, the frontend drains its HTTP
server before stopping the inventory.
