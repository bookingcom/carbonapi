# Promreader release smoke

The CarbonAPI reader uses the go-carbon module pinned in
[prom/go.mod](../prom/go.mod). This smoke was qualified with go-carbon
`v0.19.2-0.20261214210606-13af8e5eff3f` and Prometheus `v0.314.0`.
Use the CarbonAPI source revision that produced the reader binary when testing
release artifacts.

Use Go 1.27.0 from the CarbonAPI checkout.

```sh
GOWORK=off make -C prom vendor
make -C prom prom-release-smoke
```

The target builds `promreader` in vendor mode with `-tags=promreader`. To verify
an already built executable named `promreader`, pass its directory.

```sh
PROM_RELEASE_SMOKE_BIN_DIR=/absolute/path/to/bin make -C prom prom-release-smoke
```

The test launches the executable with `-config` and `-inproc-backend` on
loopback. A temporary filesystem bucket supplies a classic Prometheus TSDB
block and a bucket index. A native go-carbon part supplies the rest of the
tenant's time range. The test waits for `/ready` and sends 30 requests with
`X-Scope-OrgID` through the public `/prometheus/api/v1/` routes. It checks
statuses, decoded response bodies, exact sample float bits and annotation sets.
The vendored Prometheus engine evaluates the query cases over the generated
samples. Prometheus series provide the discovery answers, and the time-range
limit case checks the configured frontend error envelope. All generated state
and test-built executables are temporary.

## Activation

1. Run go-carbon's `make prom-release-smoke` in the matching ruler and
   Alertmanager release source before activating either component. Then run the
   CarbonAPI smoke with the reader release artifact before directing queries
   to it. Each gate has its own temporary storage and can run independently.
2. Stage the reader with `promreader -config reader.yaml -inproc-backend backend.toml`.
   Use an allowed-tenant list, `engine: strict` and the frontend split interval
   that matches the reference path. Enable `v2.enabled` and `v2.prom-read-only`
   in the backend. Disable the classic write receivers and use a loopback
   Carbonserver address. See [sealed storage](../prom/cmd/promreader/examples/sealed.toml)
   and [historical S3 blocks](../prom/cmd/promreader/examples/history-s3.toml)
   for configuration examples.
3. Check reader readiness and qualify the tenant's query and discovery
   responses against its current frontend. If the tenant runs rules, also
   verify its query and sample remote-read endpoints before starting its
   new evaluator. Switch the approved tenant's read route after those checks.

## Rollback and scope

Return the tenant's query and discovery routes to the prior frontend and check
readiness and a representative query through that route. Keep the tenant's
historical blocks, native inventory and prior configuration available. Follow
the go-carbon release rollback procedure for any evaluator or Alertmanager
changes made during the same release.

This smoke covers one tenant, synthetic float samples, a classic histogram,
the local filesystem bucket and a sealed native part. Real S3 access, real
tenant data, production authentication and routing, and performance require
release evidence from the target environment.
