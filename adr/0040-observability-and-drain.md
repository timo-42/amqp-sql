# ADR 0040 – Operational snapshots and bounded shutdown

- **Status** Proposed
- **Date** 2026-12-20

## Decision

The CLI binds a second TCP listener on `127.0.0.1:15692` by default.
Use `--metrics ADDR` to change it or `--metrics off` to disable both the
listener and the database sampler. Keep this unauthenticated plaintext
listener on a trusted network. Do not expose it publicly. Library callers
can opt into the CLI process signal handling with `serve_configured`.
The original entry points leave signals and monitoring to the caller.

The HTTP worker owns a separate epoll instance and sixteen preallocated
8 KiB buffers. It accepts a single request of at most 4 KiB per socket.
Read and write each have an absolute two second deadline. Each writable
event sends at most 2 KiB. Excess sockets are closed on acceptance.
Only GET and HEAD on the three paths from ADR 0014 are supported.

The AMQP loop publishes a fixed snapshot every 50 ms. Both threads use
nonblocking lock attempts and retain the last snapshot on contention.
Liveness expires after three seconds without loop progress. Readiness
also requires an online database session with recent pool progress
(within seven seconds), connection, message and delivery capacity,
and no pending shutdown. A broker without PostgreSQL stays unready.

The background worker in the AMQP loop samples dispatch totals, frozen
transaction ID age and dead tuples five seconds after each previous
sample finishes. It shares the maintenance pool reserve and the normal
query timeout. Validate the row count against the configured queue
capacity and publish results only on successful completion. The HTTP
worker can only read cached values. Storage totals describe the last
sample and can become stale while the database is unreachable. The
first implementation exposes only aggregate series. Per-entity
breakdowns, OpenMetrics exemplars and listener TLS remain open.

## Process shutdown

Block SIGINT and SIGTERM before spawning the worker. Consume them through
a nonblocking signalfd registered with the AMQP loop. The first signal
clears readiness and starts a configurable acceptance delay (250 ms by
default). Subsequent signals cannot extend the deadline. After the delay
remove the listening descriptor from epoll, accept one final bounded
batch, and stop scheduling new requests, background jobs and deliveries.
Finish pending database operations and flush their replies before sending
connection.close 320 or Close with amqp:connection:forced. The drain has
an eight second limit. Lost connections and exhausted cleanup capacity
still depend on the lease recovery mechanisms in ADR 0016 and later ADRs.

## Verification

The HTTP codec has fragmentation and histogram properties, malformed
request tests, a fuzz target and a benchmark. The local Pika and
PostgreSQL suites exercise pool isolation, both health checks during
an outage and recovery, both AMQP close frames, and a delayed commit
across SIGTERM followed by a restart. CI checks the exposition using
promtool. These checks do not establish latency percentiles under load.
