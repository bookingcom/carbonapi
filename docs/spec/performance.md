# Performance spec

These rules guard the request cost and tuned defaults of the Graphite and Prometheus frontends. Changes to a rule or its budget need a Before / After table in the pull request description. The test fixtures are regression budgets, not production latency or sizing promises.

## Graphite routing and batching

- A path cache receiving 100 distinct paths at one per second with a 10-second expiry retains at most 21 entries.
- A hot literal on one of eight stores incurs at most 62 backend reads over 48 renders with a 120-second route expiry, excluding cold start.
- A recovered replica rejoins a hot literal route within one cache expiry.
- Filtering 16 cached Graphite backends by namespace allocates at most one result slice.
- Sixteen identical concurrent render cache misses make one backend fetch.
- Graphite renders default to a batch size of one to preserve store cache locality.
- An opted-in backend render batch with two available metric slots collects at most two matching metrics.
- Opted-in Graphite batching caps render URLs at 8 KiB.
- Stable Graphite batching reduces 41 backend render calls to 11 without changing cache keys across repeats.
- Graphite render globs incur no preflight find in passthrough mode or on a cache hit below 100 matches, and one find on a cache hit at 100 matches.
- Graphite render preflight makes one find cache lookup only when both the configuration and request allow it, and zero otherwise.
- A Graphite expression referencing two distinct metrics and repeating one dispatches exactly two fetches before waiting.
- A Graphite Find or Info across three backends dispatches all three requests before waiting for any reply.
- A Graphite render across three backends dispatches all three requests before waiting for any reply.
- Graphite render dispatch defaults to four workers, 20,000 concurrent upstream requests, and 1,000,000 frontend and 100,000 backend queue slots.
- Graphite render dispatch defaults to a slow queue threshold of more than 10,000 metrics.
- With renders of priority 9,999 and 10,000 queued, the backend takes the smaller render first.
- An empty backend queue with a limit of 100,000 requests allocates zero request slots.
- Graphite defaults to a 600-second path cache expiry and a 300-second cluster routing cache expiry.
- Graphite defaults to a 60-second response cache lifetime and replicated memcached budgets of 50 milliseconds per lookup, one second per connection, and 50 idle connections per replica.
- Replicated memcached returns the first valid miss without waiting for a second replica to answer.
- The in-memory Graphite response cache starts one sampled expiry sweep every ten seconds.

## Graphite backend connections

- The Graphite HTTP backend selects the standard Go transport unless its synchronous transport flag is set to `1`.
- Graphite backend connections default to a 90-second idle timeout.
- Graphite gRPC stream and connection flow-control windows both default to 4 MiB.
- Graphite reloads default to warming 64 connections per HTTP backend within a five-second startup budget.
- Graphite reload prewarming uses at most 256 parallel dials, with a two-second dial timeout and a ten-second unused connection lifetime.
- Three renders using three warmed backend connections open zero additional connections.
- Ten sequential reads through the opt-in synchronous HTTP transport reuse one backend connection.
- Graphite renders default to a ten-second connection retry window with backoff from 250 milliseconds to two seconds.
- A refused render backend makes zero retries when another replica group answers with data.
- A refused render backend makes zero retries when all other replica groups in its cluster answer not found.
- A refused cluster makes zero retries when another cluster returns the requested literal.
- One unavailable cached Graphite store can fall back to an omitted replica within a one-second request budget.
- Graphite renders default to a one-second grace period for a slow replica group after the other groups cover it.
- Three renders cut a covered slow store after its 100-millisecond grace in the stalled-replica fixture.

## Graphite HTTP frontend

- Graphite frontend and backend requests default to a ten-second global timeout.
- The public Graphite HTTP write timeout is twice the global timeout, and the internal profiling listener uses 60 seconds.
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
- Graphite HTTP backends enable all three render optimizations by default: streaming decode, native gzip when built in, and packed points.
- The packed representation of the 1,440-point sparse replica fixture retains at most 1,080 bytes.
- The stock Graphite build enables the zlib-ng gzip decoder with the `zlibng` build tag.

## Graphite expression evaluation

- Ordering Graphite series by literal brace alternatives calls the filesystem glob matcher zero times.
- A Graphite offset over an owned series reuses both point buffers, while an offset over a shared series reuses neither.

## Prometheus query execution

- Two strict queries for the same expression reuse one parse even when the evaluation grid changes.
- The strict Prometheus reader defaults to a parse cache of 1,024 expressions and 8 MiB.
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

- The sealed reader profile uses four Select workers, a 400-second query timeout, zero range splitting, and 128 MiB and 32 MiB block and postings caches.
- The sealed reader profile caps fetched series at 200,000 and sets both evaluator sample and estimated memory ceilings to zero.
- The sealed and HTTPS backend profiles budget 2.5 GiB for resident labels.
- The mounted history profile uses four Select workers, 16 cache shards, a two-minute query timeout, and 24-hour range extents.
- The mounted history profile polls every 15 minutes with a one-hour index age limit, a two-hour deletion delay, and a 12-minute startup timeout.
- The mounted history profile sets lookup, header, page, disk page, and index sections caches to 128 MiB, 1 GiB, 512 MiB, 8 GiB, and 96 GiB respectively.
- The HTTPS groups profile uses four Select workers, a two-minute query timeout, 24-hour range extents, and a 512 MiB decoded response ceiling.
- The mounted history and HTTPS groups profiles admit 16 active and 48 queued queries.
- The in-process reader gives Go 70% of an explicit backend memory budget when `GOMEMLIMIT` is unset.
- Prometheus backend readiness polls every five seconds and configured tenant probes default to 30 seconds, both with two-second timeouts.
