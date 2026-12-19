# ADR 0015: Every component is built to be property-tested, fuzzed and measured

- **Status:** Proposed
- **Date:** 2026-12-19
- **Extends:** [ADR 0012](0012-verification-simulation-and-fuzzing.md)
  (simulation, fuzzing, proofs) with performance measurement, and makes all
  three part of the definition of done from the first line of code

## Context

ADR 0012 lists the verification techniques. This ADR addresses how to keep
them cheap enough that they are actually used. Retrofitting these tests
later is expensive:

- Code with hidden I/O, clocks or global state cannot be fuzzed or
  benchmarked in isolation.
- Performance that was never measured is lost unnoticed. A broker on the
  path between users and the database must not get slower release by
  release.

Two kinds of performance signal behave very differently in CI:

- **Wall-clock benchmarks** on shared CI runners are noisy, often by ±10% or
  more, so small regressions are invisible.
- **Counted work** is deterministic. Examples are instructions executed
  (Valgrind/Callgrind, via [gungraun](https://github.com/gungraun/gungraun)),
  allocations (DHAT, or our allocator guard from
  [ADR 0002](0002-static-memory-allocation.md)), and database round trips,
  rows or bytes per message counted by the core. The same commit gives the
  same number on every run, so CI can compare a PR against its base exactly
  and fail on small regressions.

For a database-backed broker, the cost that dominates is database round
trips and rows written per message, not CPU instructions. Those can be
counted in the sans-I/O core
([ADR 0012](0012-verification-simulation-and-fuzzing.md)) without a
database.

## Decision

**Testability is an architectural requirement. Every component is written so
that it can be property-tested, fuzzed and measured in isolation. Each kind
of component ships with those tests in the same change, and CI runs them on
every PR. Performance is tracked with deterministic counts on every PR and
with load tests against PostgreSQL on a schedule.**

### Definition of done per kind of component

| Component | Ships with |
|---|---|
| Decoder / parser (frames, field tables, 1.0 types, SASL, PostgreSQL messages, config, HTTP request line) | fuzz target (no panic, no hang, no allocation); round-trip property test with its encoder; instruction-count benchmark on typical and worst-case input |
| Encoder | round-trip property test; benchmark |
| Data structure (pools, fixed hash tables, topic trie, timer wheel, rings) | model-based property test against a trivially correct reference model, as for `Slab` in `crates/pool/tests/model.rs`; benchmark of its hot operations at empty, typical and full capacity |
| State machine (connection, channel, session, link, dispatcher) | property test driving random valid and invalid event sequences and checking its invariants after every step; cost-counter budget test (B4) |
| Routing / matching (topic, headers, permissions) | property test against a naive reference implementation; benchmark with adversarial patterns |

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| B1 | **Isolated components.** Core components are pure: bytes, time and randomness come in as arguments; actions come out; no global state, no I/O, no clock reads (ADR 0011 T1, Clippy `disallowed_methods`). So every component can be called directly from a property test, a fuzz target and a benchmark. | review rule; Clippy; the existence of the tests in the table above |
| B2 | **Definition of done.** A PR that adds a component of a kind listed above includes its tests and benchmarks from the table. | review checklist |
| B3 | **Instruction counts never regress silently.** Benchmarks count instructions with Callgrind. On every PR, CI runs them on the base commit and on the PR and fails if any benchmark regresses by more than the limit (default `ir=5%`). A deliberate regression is accepted with the PR label `perf-regression-accepted` and a reason in the PR. | `bench` job in CI (`scripts/bench-compare.sh`) |
| B4 | **Cost budgets per operation.** The core counts the work it asks the runtime to do: database round trips, statements, rows and bytes written, socket writes, bytes copied, timers armed. Tests run fixed scenarios (for example: 1,000 confirmed publishes to a fanout of 3 queues and their acks) and assert a budget on each count. Budgets only go down unless an ADR or PR justifies raising them. | budget tests in the normal test suite, once the core exists |
| B5 | **Hot paths do not allocate, measured.** Benchmarks and fuzz targets of hot-path code run with an allocation counter, either DHAT through gungraun or the allocator guard. Any allocation inside the measured call fails. | bench and fuzz jobs |
| B6 | **Load tests against the real system.** As soon as an end-to-end publish works, a scheduled job runs fixed `omq` load profiles against amqp-sql with PostgreSQL, and against RabbitMQ as a reference on the same runner. It records confirmed messages per second, p50/p99 publish-to-confirm and end-to-end latency, CPU time per message, PostgreSQL WAL bytes and round trips per message, and RSS (which must stay constant). Results are kept as a time series. A drop of more than 10% against the trailing median opens an alert. | scheduled `perf` workflow; later a dedicated runner for lower noise |
| B7 | **Property tests scale with the budget.** Property tests read `PROPTEST_CASES`: 256 on PRs, 16 under Miri, 4,096 nightly. Shrunk failures are committed in `proptest-regressions/` and stay as regression tests. | CI configuration |
| B8 | **Fuzzing never stops.** Every fuzz target runs 60 s on every PR and 30 min nightly, keeping its corpus between runs. A crash fails the job and uploads the reproducer, and the reproducer becomes a regression test. | `fuzz` job (`scripts/fuzz.sh`) |
| B9 | **Benchmarks are representative.** Every benchmark input set includes the common case and the worst case the limits allow (maximum frame size, maximum nesting depth, full table), so performance cliffs show up before production finds them. | review rule |

### Layout

| Path | Contents |
|---|---|
| `crates/*/tests/` | property and model-based tests (`proptest`) |
| `crates/*/benches/` | instruction-count benchmarks (`gungraun`, Linux with Valgrind) |
| `fuzz/` | cargo-fuzz targets (nightly, outside the workspace) |
| `scripts/fuzz.sh`, `scripts/bench-compare.sh` | the same commands CI runs |
| `perf/` | load profiles, baseline and results for B6 (added with the first end-to-end publish) |

Test and benchmark code runs before startup and may allocate. It opts out of
the hot-path Clippy rules with file-level `#[allow(...)]` attributes. It is
never linked into the broker: these are dev-dependencies or a separate crate.

## Consequences

- Every component costs more up front: tests, a fuzz target and a benchmark
  each time. In return, regressions in correctness, robustness and speed are
  found in the PR that causes them.
- Instruction counts are not wall-clock time. Cache misses and syscalls are
  not fully captured, which is why the load tests (B6) exist alongside them.
- Benchmarks need Linux with Valgrind, so they run in CI and in the Linux dev
  container, not natively on macOS.
- The cost counters (B4) make the most important performance property of
  this broker, database work per message, a deterministic test on every PR.

## Open questions

- Where B6 runs: GitHub-hosted runners are noisy; a dedicated runner or
  bare-metal machine gives stable numbers.
- Whether to keep instruction-count history across commits (for example
  with Bencher) or only compare each PR with its base.
