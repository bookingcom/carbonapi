# Performance spec

These rules guard the request cost and resource budgets of the Graphite and Prometheus frontends. They describe what a fix buys, so a retune that keeps the budget or invariant should still pass. Changes to a rule or its budget need a Before / After table in the pull request description. The test fixtures are regression budgets, not production latency or sizing promises.

## Graphite routing and batching

- A path cache receiving 100 distinct paths at one per second with a 10-second expiry retains at most 21 entries.
- A hot literal on one of eight stores incurs at most 62 backend reads over 48 renders with a 120-second route expiry, excluding cold start.
- A recovered replica rejoins a hot literal route within one cache expiry.
- Filtering 16 cached Graphite backends by namespace allocates at most one result slice.
- Sixteen identical concurrent render cache misses make one backend fetch.
- Without a batching opt-in, Graphite renders with different target sets reuse the store cache key of any shared literal target.
- An opted-in backend render batch with two available metric slots collects at most two matching metrics.
- Opted-in Graphite batching caps render URLs at 8 KiB.
- Stable Graphite batching reduces 41 backend render calls to 11 without changing cache keys across repeats.
- Graphite render globs incur no preflight find in passthrough mode or on a cache hit below 100 matches, and one find on a cache hit at 100 matches.
- Graphite render preflight makes one find cache lookup only when both the configuration and request allow it, and zero otherwise.
- A Graphite expression referencing two distinct metrics and repeating one dispatches exactly two fetches before waiting.
- A Graphite Find or Info across three backends dispatches all three requests before waiting for any reply.
- A Graphite render across three backends dispatches all three requests before waiting for any reply.
- Default Graphite render dispatch fits one full upstream concurrency window in either queue tier and uses at most 16 MiB of frontend queue slots.
- Default Graphite render dispatch keeps a 100-metric expansion on the fast queue and isolates a 20,000-metric expansion on the slow queue.
- With renders of priority 9,999 and 10,000 queued, the backend takes the smaller render first.
- An empty backend queue with a limit of 100,000 requests allocates zero request slots.
- Default Graphite routing entries survive a minute between queries, and cluster routes are refreshed no later than path routes expire.
- Default Graphite response caching serves entries for at most a minute, adds at most 50 milliseconds per replicated cache lookup, and bounds each replica's connection time and idle pool to one second and 50 connections.
- Replicated memcached returns the first valid miss without waiting for a second replica to answer.
- Each in-memory Graphite response cache uses one sampled expiry worker rather than scanning the whole cache under one lock.

## Graphite backend connections

- Default Graphite backend connection pools span the gap between minutely query bursts.
- Default Graphite gRPC receive credit fits a 1 MiB response without replenishment, with a per-stream window no larger than the per-connection window and at most 4 MiB of initial credit per connection.
- Default Graphite reload prewarming prepares a burst of 32 connections per HTTP backend within a five-second startup budget and at most 256 concurrent dials, with dial deadlines inside startup and unused connections lasting through startup but no longer than ordinary idle connections.
- Three renders using three warmed backend connections open zero additional connections.
- Ten sequential reads through the opt-in synchronous HTTP transport reuse one backend connection.
- Under the default Graphite retry policy, a store that refuses connections for one second recovers within three seconds, and a store that stays down takes at most ten seconds and ten connection attempts.
- A refused render backend makes zero retries when another replica group answers with data.
- A refused render backend makes zero retries when all other replica groups in its cluster answer not found.
- A refused cluster makes zero retries when another cluster returns the requested literal.
- One unavailable cached Graphite store can fall back to an omitted replica within a one-second request budget.
- Default Graphite rendering spends at most one second waiting for a slow replica once the other groups cover it.
- Three renders cut a covered slow store after its 100-millisecond grace in the stalled-replica fixture.

## Graphite HTTP frontend

- Default Graphite frontend and backend request deadlines are positive and no longer than ten seconds.
- The public Graphite HTTP write deadline leaves time to send a response after the request deadline, and the internal listener allows at least 30 seconds for profiling.
- A public Graphite Find response uses one gzip encoding when requested and zero without compression negotiation.

## Graphite allocation and encoding budgets

- A copied Graphite backend handle occupies at most 24 bytes.
- A warm Graphite gzip or deflate response saves at least four allocations versus a fresh compressor.
- Encoding a Graphite render URL with two literal targets uses at most two heap allocations.
- Building an uncompressed Graphite backend HTTP request with an existing request ID uses at most six heap allocations.
- Two Graphite renders on one backend share one resolved duration observer.
- Two Graphite results from one backend share one source cluster slice.
- Encoding 1,440 Graphite JSON datapoints uses one heap allocation.
- Aggregating eight aligned 1,440-point Graphite series uses at most 16 heap allocations.
- All three Graphite gRPC fetch methods request gzip compression.
- A buffered gzip response with 300,000 decoded bytes supplies a 300,000-byte allocation hint.
- Graphite stages at most 64 KiB of compressed gzip input and reuses response buffers up to 16 MiB.
- A default Graphite HTTP render of the 1,440-point sparse gzip fixture retains no dense point arrays while waiting for replica merge.
- The packed representation of the 1,440-point sparse replica fixture retains at most 1,080 bytes.

## Graphite expression evaluation

- Ordering Graphite series by literal brace alternatives calls the filesystem glob matcher zero times.
- A Graphite offset over an owned series reuses both point buffers, while an offset over a shared series reuses neither.

## Prometheus query execution

- Two strict queries for the same expression reuse one parse even when the evaluation grid changes.
- The strict Prometheus reader enables parse reuse by default with room for at most 1,024 expressions and an 8 MiB estimated memory budget.
- The Prometheus results cache retains at most 8 KiB after 100 distinct inserts into an 8 KiB cache.
- In-process Select exposes float samples without allocating a second sample slice.
- Strict queries over in-process history open an owned iterator and offer eligible grouped counter ranges on the first Select without HTTP.
- The strict range evaluator probes the ordered float cursor once per eligible local selector.
- The 64-point strict HTTPS range fixture fits its decoded byte limit with XOR rather than scalar samples.
- Strict instant HTTPS Select preserves both source label groups in the 64-point XOR fixture.
- A declined strict range offer retries once with XOR still enabled.
- A strict Select with an oversized prepared response reads two disjoint windows under one snapshot and stops after at most seven subdivisions.
- A strict frontend range crossing one daily boundary applies its fetch budget separately to both extents.
- One refused strict range extent cancels its blocked peer and surfaces the refusal instead of the request timeout.
- A Prometheus query queued for two seconds still gets its full one-second execution budget after admission.
- Small Prometheus JSON responses retain buffers up to 64 KiB for reuse.
- A 16-series instant Prometheus JSON response uses at most two heap allocations after warm-up.

## Prometheus reader profiles

- The sealed reader profile evaluates a range without splitting it, limits evaluation time to 400 seconds and Select fan-out to four concurrent workers, and budgets at most 160 MiB for block and postings caches combined.
- The sealed reader profile bounds source reads to at most 200,000 series without applying a second sample or estimated memory ceiling during evaluation.
- The sealed and HTTPS backend profiles budget 2.5 GiB for resident labels.
- The mounted history and HTTPS groups profiles limit queries to two minutes and Select fan-out to four concurrent workers, keep range extents within UTC days, and provide at least one cache shard per worker for mounted history or cap decoded responses at 512 MiB for HTTPS.
- The mounted history profile budgets at least four refresh opportunities before an index ages out, keeps deletion visibility longer than that age limit, and bounds startup to one refresh interval.
- The mounted history profile budgets at most 640 MiB of RAM and 105 GiB of disk cache per mount.
- The mounted history and HTTPS groups profiles cap active queries at 16 and the total of active and queued queries at 64.
- The in-process reader gives Go 70% of an explicit backend memory budget when `GOMEMLIMIT` is unset.
- A hung default Prometheus readiness probe occupies at most two seconds and no more than half of its check cycle, with a new check starting within ten seconds for a backend or one minute for a tenant.
