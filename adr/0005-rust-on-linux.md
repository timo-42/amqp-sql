# ADR 0005: Implement in Rust, Linux only

- **Status:** Accepted
- **Date:** 2026-12-18
- **Resolves:** the language decision left open by
  [ADR 0001](0001-amqp-broker-backed-by-sql.md) and
  [ADR 0002](0002-static-memory-allocation.md)

## Context

The broker is on the critical path from users to the database and must be
extremely stable. The earlier ADRs constrain the language:

- [ADR 0002](0002-static-memory-allocation.md): full control over
  allocation, no garbage collector, no hidden runtime allocations, and a
  hookable allocator.
- We write most of the hot path ourselves anyway (event loop, PostgreSQL
  client, AMQP 0-9-1 and 1.0 codecs, pools), so a large library ecosystem
  matters less than usual. TLS is the main dependency that must fit.

Candidates evaluated:

| | Rust | Zig | C | C++ |
|---|---|---|---|---|
| Memory safety | use-after-free and data races ruled out in safe code | bounds checks in safe builds; use-after-free possible | none | none |
| Fit with ADR 0002 | very good with discipline | excellent; no hidden allocations by design | excellent, manual | good |
| Compile-time enforcement of "no allocation" | yes (`no_std` without `alloc`) | by convention (no allocator passed) | no | no |
| TLS server | rustls with caller-provided buffers | none in std; bind a C library | BearSSL (no allocation, TLS 1.2 only), OpenSSL | as C |
| Language stability | stable | pre-1.0, breaking releases | stable | stable |

Garbage-collected or reference-counted languages (Go, Java/Kotlin, C#,
Erlang/Elixir, Nim, D, Swift) were ruled out by ADR 0002.

Zig was the strongest alternative: its design matches static allocation
best, and TigerBeetle shows the approach works. It lost on two points that
matter most for stability: it does not prevent use-after-free, and it is not
yet stable, so upgrades keep breaking code.

## Decision

**The broker is implemented in Rust (stable toolchain) and targets Linux
only.**

### Enforcing ADR 0002 with the compiler

The code is split so that most of it physically cannot allocate:

| Crate | Contents | Allocation |
|---|---|---|
| core crates | pools, fixed-capacity collections, broker model, routing, AMQP 0-9-1 and 1.0 codecs and state machines, PostgreSQL wire-protocol encoding | `#![no_std]` **without** `alloc`: allocating does not compile |
| runtime crate | event loop, sockets, TLS, threads, database connection I/O, startup sizing and pool allocation | `std`; allocation only during startup, checked by the allocator hook and by Clippy `disallowed_types`/`disallowed_methods` on runtime paths |
| SQLite test backend | in-memory SQLite (test only, see ADR 0001) | exempt |
| `amqp-sql` binary | CLI, configuration, migrations, admin commands | `std`; installs the `#[global_allocator]` hook from ADR 0002 |

Crate names and the exact split are settled when the workspace is created;
the rule is that anything on the hot path lives in a crate without `alloc`
unless it is the thin I/O layer.

### Code rules

- **Toolchain**: stable Rust, pinned in `rust-toolchain.toml`; no nightly
  features.
- **Panics**: `panic = "abort"` in release. Hot-path code must not panic:
  Clippy denies `unwrap_used`, `expect_used`, `indexing_slicing`, `panic`
  and similar lints in core crates; errors are returned as plain enums.
- **`unsafe`**: `#![forbid(unsafe_code)]` everywhere except the crates that
  implement pools/arenas and syscalls. Each `unsafe` block has a `SAFETY:`
  comment; those crates run under Miri in CI.
- **Dependencies**: as few as possible. Each one is justified in review,
  checked against ADR 0002, and audited with `cargo-deny`. Core crates take
  no dependencies that need `alloc`.

### Linux only

- Production and CI run on Linux. Development on other systems happens in a
  Linux container or VM.
- Linux-specific features may be used freely: `epoll`, `io_uring`,
  `mlockall`, `MAP_POPULATE`, `SO_REUSEPORT`, `memfd`, `signalfd`/`eventfd`.
- **Event loop**: hidden behind one interface with an `epoll` backend first,
  because it works in every environment, including containers whose seccomp
  profile blocks `io_uring` (as Docker's default profile does). An
  `io_uring` backend with registered buffers may be added later if
  measurements justify it.

### TLS

- `rustls` through its unbuffered API with caller-provided buffers. The
  crypto provider is chosen by measuring its allocations; whatever remains
  during handshakes is the documented exception from ADR 0002.

## Consequences

- Most of ADR 0002 is enforced by the compiler rather than by review: hot
  path code that allocates does not build.
- Memory-safety bugs, the main remaining crash risk once memory is static,
  are ruled out outside of reviewed `unsafe` blocks.
- Writing Rust without `alloc` is a narrower style than usual: no `Vec`,
  `String`, `Box`, `format!` or most of crates.io in core crates. Contributors
  need to learn it.
- `tokio`, `sqlx` and most async crates are not used; we own the event loop
  and the PostgreSQL client.
- Linux only: no native macOS or Windows builds. Porting later means adding
  an event-loop backend (e.g. `kqueue`) and replacing Linux-only calls.
