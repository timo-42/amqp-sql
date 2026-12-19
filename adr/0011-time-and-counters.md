# ADR 0011: Monotonic time for decisions, counters that cannot overflow

- **Status:** Accepted
- **Date:** 2026-12-18

## Context

A broker that runs for years will see clock jumps, leap seconds and counters
reaching their maximum. Failures of this kind tend to appear after months of
uptime, on every machine at once:

- **Cloudflare, 2017.** DNS servers measured durations with the wall clock. A
  leap second made a duration negative, the negative value reached a function
  that panics on negative input, and DNS resolution failed
  ([Cloudflare](https://blog.cloudflare.com/how-and-why-the-leap-second-affected-cloudflare-dns/)).
- **Boeing 787.** A counter overflowed after 248 days of continuous power.
  All generator control units powered up together failed at the same moment
  ([FAA AD](https://www.federalregister.gov/documents/2015/05/01/2015-10066/airworthiness-directives-the-boeing-company-airplanes)).
- **Linux jiffies.** Linux starts its 32-bit jiffies counter five minutes
  before it wraps, so wraparound bugs show up soon after boot instead of
  after 497 days
  ([LKML](https://lkml.iu.edu/hypermail/linux/kernel/0302.1/1953.html)).
- **Linux clocks.** `CLOCK_REALTIME` jumps. `CLOCK_MONOTONIC` never goes
  backwards but stops during suspend, while `CLOCK_BOOTTIME` keeps counting
  through suspend
  ([clock_gettime(2)](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)).

AMQP has its own wrap-around counters. 1.0 delivery ids and transfer ids use
RFC 1982 serial number arithmetic. 0-9-1 delivery tags and publish sequence
numbers are 64-bit. Several instances, each with its own clock, share one
database, so comparing timestamps written by different machines is unsafe.

## Decision

**Durations, deadlines and timeouts use only the monotonic clock. Wall-clock
time is used only where a protocol or a person needs a calendar time. Every
counter has a declared width, a declared overflow behaviour, and either
wraps by design or cannot overflow within the system's lifetime.**

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| T1 | **Monotonic time for decisions.** Timeouts, heartbeats, deadlines, rate limiters, backoff, lease renewal timing and per-turn budgets use `CLOCK_MONOTONIC` (or `CLOCK_BOOTTIME`), held as `u64` nanoseconds behind one clock interface. Core crates never read a clock; time is passed in ([ADR 0012](0012-verification-simulation-and-fuzzing.md)). | Clippy `disallowed_methods` for `SystemTime::now`/`Instant::now` outside the runtime clock module |
| T2 | **Wall clock only where required.** It is used for the AMQP `timestamp` property, `x-death` times, log records, and conversion of absolute expiry times (1.0 `absolute-expiry-time`). It never drives control flow inside one instance. | review rule; simulation test steps the wall clock by ±1 h and inserts a leap second: no behaviour change |
| T3 | **One clock across instances: the database's.** Message expiry (TTL), lease expiry and queue expiry (`x-expires`) are stored as absolute times computed from the database's clock (`now()`/`clock_timestamp()` in the transaction that writes them) and compared against the database clock. Two instances' wall clocks are never compared. | simulation with instances whose clocks are skewed by minutes: no early or late expiry, no double lease |
| T4 | **Durations are never negative.** Subtracting two monotonic times uses saturating arithmetic. Anything computed from wall-clock values is validated before use: negative or absurd values are clamped and counted. | unit and property tests |
| T5 | **Counters wrap only where the protocol says so.** AMQP 1.0 delivery ids, transfer ids and handles use RFC 1982 serial number arithmetic with explicit wrapping types. Every other counter is a 64-bit integer whose time to overflow, at the maximum possible rate, is more than 100 years, and that figure is written next to its definition. This covers delivery tags, publish sequence numbers, message sequence numbers, slot generations and metrics. | review rule; doc comment required on counter types (lint by grep) |
| T6 | **Counters start near their wrap point in tests.** In test and simulation builds every wrapping counter (and every bounded generation counter) starts a few steps before it wraps, as Linux does with jiffies. | test configuration; the conformance suites run in this mode as well |
| T7 | **Slot generations cannot alias.** Pool handles carry a generation that is at least 32 bits wide. If one slot is reused so often that its generation would wrap, the slot is retired instead of reused. | unit test in `pool` |
| T8 | **Long uptime is simulated.** A simulation advances virtual time by 10 years at maximum message rates and checks that no assertion fires and no counter overflows. | scheduled long-running simulation job ([ADR 0012](0012-verification-simulation-and-fuzzing.md)) |
| T9 | **Timer processing is bounded after a stall.** If the process is paused (by a VM, `SIGSTOP` or GC elsewhere on the host), overdue timers are processed in bounded batches, and timeouts that expired during the pause do not all fire in one unbounded burst. | test: pause the process for 10 s under load |

## Consequences

- Clock adjustments on any host, including leap seconds and NTP steps, do not
  change broker behaviour. TTLs stay correct across instances.
- Every expiry decision needs the database's time. The broker keeps an
  estimate of the offset between its monotonic clock and the database clock,
  refreshed on every round trip, so it can schedule expiry work locally
  without querying the database each time.
- Counter types need a little more ceremony: explicit wrapping or checked
  types, and a documented overflow horizon.

## Open questions

- `CLOCK_MONOTONIC` vs `CLOCK_BOOTTIME` for peer timeouts. With `BOOTTIME`, a
  suspended VM times out its peers when it resumes. With `MONOTONIC`, it
  carries on as if no time had passed.
- How accurate the database clock offset estimate must be for TTL (likely
  much less than a second is enough, as RabbitMQ's TTL is not precise either).
