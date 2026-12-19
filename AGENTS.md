# AGENTS.md

Guidance for coding agents working in this repository.

## Project

A Rust library and CLI (Linux only) implementing a full AMQP 0-9-1 and AMQP 1.0 broker that
persists exchanges, queues, bindings and messages in PostgreSQL. An in-memory
SQLite backend exists for tests only and is exempt from the hard rules below.
AMQP is the only external interface, apart from a read-only `/metrics` and
health listener ([ADR 0014](adr/0014-observability-metrics-endpoint-no-traces.md)). See [ADR 0001](adr/0001-amqp-broker-backed-by-sql.md).

## Hard rules

- **No heap allocation after startup.** All memory comes from pools
  allocated at startup and sized by configuration. Runtime paths must not use
  growable collections, heap strings, boxed or reference-counted objects,
  string formatting or allocating dependencies. See [ADR 0002](adr/0002-static-memory-allocation.md).
- **Acknowledge only what the database has committed.** Any protocol reply
  that promises durability is sent only after the database transaction
  behind it has committed, regardless of internal queues or buffers. See
  [ADR 0003](adr/0003-acknowledge-only-committed-state.md).
- **Upstream test suites define conformance.** Every protocol is covered by
  several upstream suites in CI. Excluding a test needs an entry with a
  reason in the exclusion list. See
  [ADR 0004](adr/0004-upstream-conformance-tests.md).
- **Hot-path crates are `#![no_std]` without `alloc`.** Only the thin I/O
  runtime and the CLI use `std`. Stable toolchain only, no panics on the hot
  path, `unsafe` only in pool/syscall crates with `SAFETY:` comments. See
  [ADR 0005](adr/0005-rust-on-linux.md).
- **Nothing waits or loops without a bound.** Every state that waits on a
  peer, client or the database has an armed deadline; every loop, retry and
  graph walk has a configured limit; no recursion. See
  [ADR 0006](adr/0006-bound-every-wait-and-loop.md).
- **Overload becomes fair backpressure.** Acks keep flowing while publishers
  are blocked, one client or vhost cannot starve others, rejection is O(1),
  and the broker recovers without a restart. See
  [ADR 0007](adr/0007-overload-backpressure-and-fairness.md).
- **Errors close the smallest scope; broken invariants abort.** No swallowed
  errors, assertions stay on in release, all state lives in PostgreSQL
  (crash-only). See [ADR 0008](adr/0008-contain-failures-crash-only.md).
- **All input is untrusted**: client bytes, configuration and database rows
  are validated against limits; decoders are total and fuzzed. See
  [ADR 0009](adr/0009-untrusted-input.md).
- **Keep PostgreSQL healthy**: reclaim space by partition truncate/drop, no
  long transactions, NOTIFY is only a hint, resolve unknown commit outcomes,
  check durability settings. See
  [ADR 0010](adr/0010-postgresql-usage-invariants.md).
- **Monotonic time for decisions, no counter overflow.** See
  [ADR 0011](adr/0011-time-and-counters.md).
- **Every invariant has a test, simulation property or proof**, and the core
  stays sans-I/O and deterministic. See
  [ADR 0012](adr/0012-verification-simulation-and-fuzzing.md).
- **Built to be property-tested, fuzzed and measured.** Each new decoder,
  data structure, state machine or matcher ships with its property tests,
  fuzz target and benchmark in the same change; instruction counts and cost
  budgets must not regress. See
  [ADR 0015](adr/0015-built-for-property-fuzz-and-performance-testing.md).

## Layout and commands

| Path | Contents |
|---|---|
| `crates/pool` | fixed-capacity slabs over caller-provided memory (`no_std`, no `alloc`) |
| `crates/core` | broker core: limits, model, routing (`no_std`, no `alloc`) |
| `crates/protocol` | AMQP 0-9-1 / 1.0 detection and codecs (`no_std`, no `alloc`) |
| `crates/runtime` | thin `std` I/O layer: startup allocation, allocator guard, listener |
| `crates/cli` | the `amqp-sql` binary |
| `crates/*/tests/`, `crates/*/benches/` | property/model tests (`proptest`) and instruction-count benchmarks (`gungraun`) (ADR 0015) |
| `fuzz/` | cargo-fuzz targets (nightly, outside the workspace) (ADR 0015) |
| `conformance/` | upstream conformance suites, metric and baseline (ADR 0004) |

```sh
cargo fmt --all && cargo clippy --workspace --all-targets && cargo test --workspace
./scripts/check-no-alloc.sh                 # hot-path crates stay no_std without alloc
cargo run -p amqp-sql -- serve --listen '[::]:5672'
./scripts/fuzz.sh 60                        # every fuzz target, 60 s each (nightly + cargo-fuzz)
./scripts/bench-compare.sh origin/main      # instruction counts vs main (Linux + valgrind + gungraun-runner)
```

New hot-path crates must be added to `scripts/check-no-alloc.sh`. Startup-only
allocation in `std` crates needs `#[allow(clippy::disallowed_types)]` (or
`_macros`/`_methods`) with a comment saying why it runs before startup completes.

## Architecture Decision Records

Read the relevant ADR before changing the area it covers. New decisions get a
new numbered file in `adr/` and a row in this table.

| ADR | When to read |
|---|---|
| [0001 – AMQP broker backed by PostgreSQL](adr/0001-amqp-broker-backed-by-sql.md) | Before any work on project scope, component layout (library + CLI), the AMQP 0-9-1 or 1.0 protocol implementations, cross-protocol message mapping, broker features (DLX, TTL, limits, priorities, streams, vhosts, permissions, policies), the storage backends or the tech stack. |
| [0002 – Allocate all memory at startup, no heap allocation afterwards](adr/0002-static-memory-allocation.md) | Before writing or reviewing any code that runs after startup, adding a dependency, adding a configurable limit, or touching buffers, pools, the event loop, the database clients, TLS or logging. |
| [0003 – Acknowledge only what the database has committed](adr/0003-acknowledge-only-committed-state.md) | Before touching publisher confirms, transactions (0-9-1 `tx`, 1.0 coordinator), dispositions/acks, topology declares, delivery of messages to consumers, batching/group commit, or database durability settings. |
| [0004 – Prove conformance with multiple upstream test suites](adr/0004-upstream-conformance-tests.md) | Before adding, changing or excluding tests, touching CI, claiming a protocol feature works, or changing behaviour that clients observe. |
| [0005 – Implement in Rust, Linux only](adr/0005-rust-on-linux.md) | Before creating or restructuring crates, adding a dependency, using `unsafe`, choosing the toolchain or lints, touching the event loop or TLS, or using platform-specific APIs. |
| [0006 – Every wait has a deadline, every loop has a bound](adr/0006-bound-every-wait-and-loop.md) | Before writing code that waits on a socket, client, timer or the database; adding a timeout, retry, loop or graph walk; touching connection states, heartbeats, `consumer_timeout`, TCP options or DDL. |
| [0007 – Overload degrades into backpressure, fairly and cheaply](adr/0007-overload-backpressure-and-fairness.md) | Before touching flow control (`connection.blocked`, `channel.flow`, 1.0 credit), the frame reader, event-loop scheduling, group commit batching, connection acceptance, per-vhost limits, `basic.get`, or recovery after outages. |
| [0008 – Contain failures to their scope; crash only on broken invariants](adr/0008-contain-failures-crash-only.md) | Before writing error handling, assertions or arithmetic on the hot path; choosing a close code; touching startup recovery, leases between instances, shutdown or stored-message checksums. |
| [0009 – All input is untrusted: wire, configuration and database](adr/0009-untrusted-input.md) | Before writing or changing any decoder, field-table or 1.0 type parsing, SASL, configuration loading, loading rows from the database, pattern matching (topics, permissions, policies), or routing across exchange/DLX graphs. |
| [0010 – Use PostgreSQL so it stays healthy for years](adr/0010-postgresql-usage-invariants.md) | Before changing the schema, storage layout, dequeue queries, LISTEN/NOTIFY, transactions, the PostgreSQL client or its session settings, failover handling, migrations or database monitoring. |
| [0011 – Monotonic time for decisions, counters that cannot overflow](adr/0011-time-and-counters.md) | Before reading a clock, implementing TTL/expiry/leases/timeouts, or adding a counter, sequence number, delivery tag, id or generation. |
| [0012 – Prove the invariants with simulation, fault injection and fuzzing](adr/0012-verification-simulation-and-fuzzing.md) | Before structuring core crates (sans-I/O), adding I/O or time to the core, writing tests, fuzz targets or proofs, or moving an ADR with invariants to Accepted. |
| [0013 – Operate safely on Linux: startup checks, shutdown, health, logs, hardening](adr/0013-operations-and-linux-runtime.md) | Before touching startup checks, signals, the epoll loop or socket options, `accept`, shutdown/draining, schema compatibility across versions, health/watchdog, logging, metrics, TLS certificate handling or process privileges. |
| [0014 – Observability: read-only `/metrics` endpoint; trace context propagated, not emitted](adr/0014-observability-metrics-endpoint-no-traces.md) | Before adding or renaming a metric, touching the observability listener or health endpoints, handling `traceparent`/`tracestate` or other message headers across protocols, or adding any tracing or telemetry export. |
| [0015 – Every component is built to be property-tested, fuzzed and measured](adr/0015-built-for-property-fuzz-and-performance-testing.md) | Before adding any decoder, encoder, data structure, state machine or matcher; touching tests, benchmarks, fuzz targets or their CI jobs; or changing code on a hot path whose performance is measured. |
