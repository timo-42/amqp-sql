# AGENTS.md

Guidance for coding agents working in this repository.

## Project

A Rust library and CLI (Linux only) implementing a full AMQP 0-9-1 and AMQP 1.0 broker that
persists exchanges, queues, bindings and messages in PostgreSQL. An in-memory
SQLite backend exists for tests only and is exempt from the hard rules below.
AMQP is the only external interface. See [ADR 0001](adr/0001-amqp-broker-backed-by-sql.md).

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

## Layout and commands

| Path | Contents |
|---|---|
| `crates/pool` | fixed-capacity slabs over caller-provided memory (`no_std`, no `alloc`) |
| `crates/core` | broker core: limits, model, routing (`no_std`, no `alloc`) |
| `crates/protocol` | AMQP 0-9-1 / 1.0 detection and codecs (`no_std`, no `alloc`) |
| `crates/runtime` | thin `std` I/O layer: startup allocation, allocator guard, listener |
| `crates/cli` | the `amqp-sql` binary |
| `conformance/` | upstream conformance suites, metric and baseline (ADR 0004) |

```sh
cargo fmt --all && cargo clippy --workspace --all-targets && cargo test --workspace
./scripts/check-no-alloc.sh                 # hot-path crates stay no_std without alloc
cargo run -p amqp-sql -- serve --listen '[::]:5672'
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
