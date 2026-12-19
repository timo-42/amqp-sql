# ADR 0008: Contain failures to their scope; crash only on broken invariants

- **Status:** Proposed
- **Date:** 2026-12-18
- **Builds on:** [ADR 0003](0003-acknowledge-only-committed-state.md) (the
  database holds all promised state) and [ADR 0005](0005-rust-on-linux.md)
  (`panic = "abort"`, no panics on the hot path)

## Context

There are two different kinds of failure, and handling them the same way is
a common cause of outages:

- **Operating errors** are expected: a client sends garbage, a socket
  resets, the database times out, a limit is reached. They must be handled,
  and only the part of the system they belong to should be affected.
- **Broken invariants** mean the broker's own state is wrong, for example a
  handle points to the wrong slot or a counter goes negative. Continuing
  spreads the corruption. TigerBeetle: "The only correct way to handle
  corrupt code is to crash", and its assertions stay on in production, which
  "downgrades a catastrophic safety violation to an availability violation"
  ([TIGER_STYLE](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md),
  [TigerBeetle blog](https://tigerbeetle.com/blog/2026-08-20-protocol-aware-dst)).

Evidence that error handling is where reliability is won or lost:

- In 198 failures of Cassandra, HBase, HDFS, MapReduce and Redis, 92% of the
  catastrophic ones came from wrong handling of non-fatal errors that the
  code had explicitly signalled. 35% fit three trivial patterns:
  - an empty handler, or one that only logs,
  - aborting the whole system on an overly broad error,
  - a `TODO` in the handler.

  58% would have been caught by simply testing the error path
  ([Yuan et al., OSDI 2014](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/yuan)).
- Cloudflare's 18 Nov 2025 outage was a Rust `unwrap()` on an error returned
  when a generated input exceeded a preallocated limit. A recoverable input
  error took down the proxy
  ([Cloudflare](https://blog.cloudflare.com/18-november-2025-outage/)).
- Crash-only software: if all durable state lives in a dedicated store,
  "stop = crash, start = recover". Recovery then runs on every start and
  stays tested
  ([Candea & Fox, HotOS 2003](https://www.usenix.org/legacy/events/hotos03/tech/full_papers/candea/candea.pdf)).
  Erlang supervisors add restart limits so a crash loop escalates instead of
  spinning
  ([OTP](https://www.erlang.org/doc/system/sup_princ.html)).

## Decision

**Operating errors are handled and confined to the smallest protocol scope
they affect. Broken invariants abort the process at once. The broker is
crash-only: it keeps no state outside PostgreSQL that a crash could lose,
and every start runs the recovery path.**

### Error scopes

| Error | Scope closed | Example |
|---|---|---|
| bad method or argument within a channel or link | channel (0-9-1 `channel.close` with a reply code) / link (`detach` with an error) | `basic.publish` to an exchange that does not exist |
| framing or protocol violation, failed authentication, connection deadline | connection (`connection.close` / `close` with an error) | frame larger than `frame_max` |
| database statement failure | the operations in that statement or transaction; for outcome unknown, see [ADR 0010](0010-postgresql-usage-invariants.md) | serialization failure, timeout |
| database unavailable | none: backpressure and retries (ADR 0007), clients' operations wait or fail | failover |
| broken internal invariant | **process abort** | slot generation mismatch on a live handle |

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| F1 | An operating error never ends the process. It closes the smallest affected scope with the protocol-correct error code, and every other connection keeps working. | fuzz and fault tests run alongside a healthy client that must see no disruption |
| F2 | No error is swallowed. No `let _ =` on a `Result`, no `.ok()` that throws an error away, and no `TODO`/`FIXME` in an error branch. Each handler does at least one of: close a scope, retry within budget, or return the error. Logging alone does not count. | Clippy (`let_underscore_must_use`, `unused_must_use` as errors); a CI grep |
| F3 | Every error branch on a path from a socket or the database has a test that forces it. | fault-injection points in the I/O layer; coverage report on error branches |
| F4 | Assertions stay on in release builds. They check invariants: preconditions, postconditions, handle generations, counter ranges, state-machine transitions. With `panic = "abort"`, a failed assertion ends the process. The target is at least two assertions per non-trivial function on the hot path, as in TIGER_STYLE. | CI checks that release builds keep `assert!`; assertion density reported per crate |
| F5 | Assertions are never used for input validation. Anything that comes from outside (clients, configuration, database rows, the OS) is validated with error handling ([ADR 0009](0009-untrusted-input.md)). A failed assertion is always a bug in this broker. | review rule; fuzzing must never hit an assertion |
| F6 | Release builds have `overflow-checks = true`. Hot-path code uses `checked_*`/`wrapping_*` arithmetic chosen explicitly (`clippy::arithmetic_side_effects`). An unexpected overflow is a broken invariant. | test on the profile settings; Clippy |
| F7 | **Crash-only.** All state that matters lives in PostgreSQL. The broker holds no state that a `kill -9` could lose. That covers promised messages, unacked deliveries, consumer leases and topology. | simulation and integration: `kill -9` at random points under load, restart, check ADR 0003 properties |
| F8 | **Recovery runs on every start.** Startup always reclaims expired leases, requeues deliveries held by dead instances and resumes unfinished maintenance. A clean shutdown drains and then exits through the same path as a crash, with no separate "clean state" format. | the same recovery tests run after clean and unclean stops |
| F9 | **Ownership is a lease.** Anything an instance owns in the shared database (consumers, deliveries, queue dispatch) has a lease with a TTL that the instance renews. Another instance takes it over only after it has expired. An instance that cannot renew its leases stops acting on them before they expire. | simulation: partition one instance from the database; no double ownership |
| F10 | **Restart loops are visible.** The shipped systemd unit uses `Restart=on-failure` with `StartLimitIntervalSec`/`StartLimitBurst`. The broker logs at startup why the previous run ended, if it can tell (for example from the systemd exit status). | unit file test; documentation |
| F11 | **Corruption of stored data is detected.** Each stored message carries a checksum that is checked when the message is read back from the database, before delivery. A mismatch is an operating error confined to that message (it is dead-lettered with a reason), not a crash, because the cause is outside the broker. | test that corrupts a row and expects it to be dead-lettered |

## Consequences

- A broker bug costs availability (a restart) instead of correctness (wrong
  deliveries or acks). Because the broker is crash-only and the database
  holds the state, a restart is cheap and safe.
- With several instances sharing the database, one instance crashing does
  not stop service. Clients reconnect to the others and leases move over.
- Assertions in release cost some CPU. Expensive checks (whole-structure
  validation) are allowed only in debug builds and simulation, and cheap
  checks are kept in release.
- Every error branch needs a test, which is a lot of test code. Fault
  injection in the I/O layer is built in from the start to make this
  practical ([ADR 0012](0012-verification-simulation-and-fuzzing.md)).

## Open questions

- Lease duration and renewal interval, and how they interact with the
  database timeouts in ADR 0006.
- Checksum algorithm for stored messages (CRC32C or a fast 64-bit hash), and
  whether it covers properties or only the body.
