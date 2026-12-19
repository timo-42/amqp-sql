# ADR 0012: Prove the invariants with simulation, fault injection and fuzzing

- **Status:** Proposed
- **Date:** 2026-12-18
- **Complements:** [ADR 0004](0004-upstream-conformance-tests.md) (upstream
  suites prove protocol behaviour; this ADR proves robustness)

## Context

The other ADRs state invariants. Upstream conformance suites (ADR 0004) check
that clients see correct protocol behaviour when everything works. They do
not check what happens when the database stalls between `COMMIT` and the
reply, a client sends a malformed frame, a clock jumps, or two instances
disagree about a lease. Those are the failures that matter for stability,
and they are rare and timing-dependent, so ordinary tests do not find them.

What works in practice:

- **Deterministic simulation testing.**
  - FoundationDB runs the whole cluster single-threaded and deterministically
    under simulated machines, disks and networks. It injects faults and runs
    tens of thousands of simulations nightly, and any failure reproduces from
    its seed
    ([FoundationDB](https://apple.github.io/foundationdb/testing.html)).
  - TigerBeetle's VOPR simulates about 2 years of operation per day of
    testing, including corrupt reads and writes
    ([TigerBeetle](https://tigerbeetle.com/blog/2023-07-11-we-put-a-distributed-database-in-the-browser/)).
  - Antithesis applies the same idea to whole systems
    ([Antithesis](https://antithesis.com/docs/introduction/how_antithesis_works/)).
- **Testing error handling.** Simple tests of error-handling code would have
  prevented 58% of catastrophic failures in a study of five distributed
  systems
  ([Yuan et al.](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/yuan)).
- **Fuzzing protocol parsers** finds the input-validation bugs behind broker
  CVEs ([ADR 0009](0009-untrusted-input.md)) with tools such as
  [cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz.html) and
  [OSS-Fuzz](https://google.github.io/oss-fuzz/getting-started/new-project-guide/rust-lang/).
- **Rust tools.**
  - [proptest](https://github.com/proptest-rs/proptest) for properties with
    shrinking.
  - [Kani](https://model-checking.github.io/kani/) to prove the absence of
    panics and overflow in small functions.
  - [Miri](https://github.com/rust-lang/miri) for undefined behaviour in
    `unsafe` code.
  - [loom](https://github.com/tokio-rs/loom) and
    [shuttle](https://github.com/awslabs/shuttle) for concurrency.
- **Jepsen** has found acknowledged-write loss in RabbitMQ
  ([Jepsen](https://aphyr.com/posts/315-jepsen-rabbitmq)), Kafka and NATS
  JetStream ([Jepsen](https://jepsen.io/analyses/nats-2.12.1)). It checks
  exactly the property ADR 0003 promises.

## Decision

**The broker core is a deterministic state machine with all I/O, time and
randomness injected. Every invariant in ADRs 0002–0011 is checked by at least
one automated test, simulation property or proof, and CI keeps running them.**

### Architecture requirement: sans-I/O core

- The core crates (`protocol`, `core`, the PostgreSQL wire-protocol encoder)
  take bytes, time and random numbers as inputs and return actions such as
  bytes to send, database requests and timers to arm. They never do I/O,
  never read a clock and never create randomness.
- The runtime crate is the only place that touches sockets, clocks and the
  database. It is kept thin.
- The same core runs in production and in the simulator.

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| V1 | **Deterministic core.** For a given seed and input sequence, the core produces a byte-identical trace of actions. | CI runs each simulation seed twice and compares the traces |
| V2 | **Simulation of the whole system.** A simulator runs several broker instances, many clients and a simulated database in one process. It injects connection drops, packet delay and loss, commit failures, commit outcome unknown, slow and stalled queries, failover to a read-only node, process kills at any point, clock jumps and skew, and pool exhaustion. | the simulator itself; CI runs a fixed seed budget on every PR and a continuous job on `main` |
| V3 | **Simulation checks the promises.** After every simulated run, a checker verifies: no confirm or `accepted` without a matching commit (ADR 0003); no confirmed message is lost; duplicates appear only after a failure and are marked redelivered; per-queue order holds where AMQP requires it; leases never have two owners; memory pools return to empty. | checker in the simulator; a Jepsen-style queue checker for real-database runs |
| V4 | **Every failing seed becomes a regression test.** | seeds in a committed corpus, run on every PR |
| V5 | **Fault injection in the real runtime.** The runtime's syscall and database layers have injection points that can return `EINTR`, `EAGAIN`, `ECONNRESET`, `EMFILE`, short reads and writes, and database errors by SQLSTATE. Every error branch on these paths is reached by a test (ADR 0008 F3). | coverage report of error branches, with a CI floor |
| V6 | **Every decoder is fuzzed.** Each decoder from ADR 0009 I1 has a cargo-fuzz target that asserts no panic, no hang and (with the allocator guard from ADR 0002) no allocation. CI runs each target for a time budget on every PR; a scheduled job runs them longer. The corpus is committed. | cargo-fuzz jobs |
| V7 | **Encoders and decoders agree.** `decode(encode(x)) == x` for all valid values, and `encode(decode(b)) == b` for canonical encodings. | proptest; regressions committed in `proptest-regressions/` |
| V8 | **Small functions are proven.** Frame header parsing, length checks, serial number arithmetic and pool handle validation have Kani proofs of no panic and no overflow. | Kani job in CI |
| V9 | **`unsafe` passes Miri; concurrency passes loom or shuttle.** Every crate with `unsafe` runs its tests under Miri. Every lock-free or shared-memory structure (log ring, cross-thread queues) has loom or shuttle tests. | CI jobs (Miri for `pool` already exists) |
| V10 | **Real-world fault tests.** Integration tests run the real broker against real PostgreSQL. Using `iptables`, `tc`, `SIGSTOP` and `kill -9` (on the broker and on PostgreSQL), they cover the scenarios that the other ADRs list as "verified by", including failover with Patroni or a promoted replica. | scheduled CI job on Linux runners |
| V11 | **Soak test.** A long run at pool saturation, with clients connecting and disconnecting, checks that RSS stays constant, there are zero allocations after startup (ADR 0002), dead tuples in hot tables stay bounded (ADR 0010 P1), and latency stays flat. | scheduled job, at least 24 h per release |
| V12 | **Invariants are traceable.** Each invariant ID (D1, O1, F1, I1, P1, T1, …) appears in the test or proof that checks it. A script lists IDs from the ADRs with no matching test, and the list is published with the conformance metric. | `scripts/` check; report in CI, enforced when an ADR moves to Accepted |

## Consequences

- The core has to be written sans-I/O from the start. Retrofitting
  determinism later is very hard, so this constrains even the first protocol
  code.
- Building the simulator and its database model is a significant project. It
  pays off because the bugs it finds are the ones that cause outages and that
  no ordinary test finds.
- The simulated database must follow PostgreSQL's semantics where the broker
  depends on them (isolation, commit, lock timeouts, read-only failover).
  Where it does not, the real-database fault tests (V10) catch the gap.
- CI gets slower and more expensive: fuzzing, simulation, Kani and soak jobs
  run on a schedule, and only bounded budgets run on every PR.

## Open questions

- Our own simulator vs. building on turmoil or madsim. Both assume tokio-style
  async, which ADR 0005 rules out for the broker, so our own simulator around
  the sans-I/O core is likely simpler.
- Whether to use Antithesis or a similar service once the broker is usable.
- How to run the upstream suites from ADR 0004 against a broker running in
  the simulator, to reuse their coverage.
