# ADR 0009: All input is untrusted: wire, configuration and database

- **Status:** Accepted
- **Date:** 2026-12-18

## Context

The broker parses three kinds of input: bytes from clients, its own
configuration, and rows from the shared database. Each has caused large
outages in other systems:

- **Wire input.**
  - In CVE-2026-66079, a ~19-byte unauthenticated AMQP 1.0 SASL frame
    declaring an array of `0xFFFFFFFF` elements made RabbitMQ build a huge
    list and kill its VM
    ([Red Hat](https://bugzilla.redhat.com/show_bug.cgi?id=2539722)).
  - CVE-2021-22116 was another RabbitMQ AMQP 1.0 denial of service caused
    by bad input validation
    ([Red Hat](https://bugzilla.redhat.com/show_bug.cgi?id=1961638)).
  - ActiveMQ CVE-2023-46604 was remote code execution through
    deserialization before authentication
    ([Apache](https://activemq.apache.org/news/cve-2023-46604)).
- **Configuration and generated data.**
  - Cloudflare, 2019: a regular expression with catastrophic backtracking
    used all CPU worldwide for 27 minutes
    ([Cloudflare](https://blog.cloudflare.com/details-of-the-cloudflare-outage-on-july-2-2019/)).
  - Cloudflare, 18 Nov 2025: a generated file exceeded a preallocated limit
    of 200 entries, and code that trusted the file crashed
    ([Cloudflare](https://blog.cloudflare.com/18-november-2025-outage/)).
  - CrowdStrike, July 2024: content used a 21st input field that the
    interpreter did not supply, which caused an out-of-bounds read on
    millions of machines
    ([RCA](https://www.crowdstrike.com/wp-content/uploads/2024/08/Channel-File-291-Incident-Root-Cause-Analysis-08.06.2024.pdf)).
  - The lesson both companies drew: treat internally generated
    configuration like user input.
- **Shared database.** Other broker instances, other versions of this broker
  during an upgrade, and operators running SQL all write to the same
  database. Rows can violate the limits this instance was started with.
- **Routing input.** Topologies can contain cycles. RabbitMQ detects cycles
  in exchange-to-exchange bindings and dead-letter chains so that each queue
  gets at most one copy and dead-lettering does not loop forever
  ([e2e](https://www.rabbitmq.com/docs/e2e), [DLX](https://www.rabbitmq.com/docs/dlx)).

## Decision

**Every byte the broker reads from outside its own memory is validated
against explicit limits before it is used: client frames, configuration,
database rows and OS responses. Validation is total: any input produces
either a valid value or an error, never a panic, an out-of-bounds access, a
hang or an allocation.**

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| I1 | **Decoders are total.** Every decoder (protocol header, 0-9-1 frames and methods, field tables, 1.0 type system and performatives, SASL, PostgreSQL wire messages) returns a value or an error for any byte sequence. It never panics, never reads out of bounds and never loops without a bound. | cargo-fuzz target per decoder ([ADR 0012](0012-verification-simulation-and-fuzzing.md)); Kani proofs for small fixed decoders |
| I2 | **Lengths and counts are checked before use.** Every length, size or element count read from the wire is checked against the bytes actually available and against the configured limit before anything relies on it. Work and memory never scale with a declared count, only with bytes actually received. | fuzz plus targeted tests: `0xFFFFFFFF` counts and lengths in every compound type |
| I3 | **Nesting depth is bounded.** Nested 0-9-1 field tables and arrays, and nested 1.0 compound types, are limited by a configured depth. Parsing is iterative with a fixed-size stack (no recursion, ADR 0006 D9). | test with 10,000 levels of nesting: clean error |
| I4 | **Frame size before negotiation is minimal.** Before `tune-ok`/`open` is processed, the broker accepts only the protocol minimum frame size (4096 for 0-9-1, 512 for 1.0). Pre-authentication input is limited to what authentication needs. | test: an oversized frame before authentication closes the connection |
| I5 | **No backtracking matchers.** Topic routing, permission patterns and policy patterns run in time linear in the input, with bounded words and depth. Regex patterns in permissions and policies (RabbitMQ semantics) use an engine with linear-time guarantees, compiled at definition time into preallocated storage, never on the hot path. | benchmarks with adversarial patterns; a ban on backtracking regex crates in `deny.toml` |
| I6 | **Routing graph cycles are bounded.** Exchange-to-exchange routing delivers at most one copy per queue, using a fixed-size visited set. Dead-letter cycles with no consumer rejection anywhere in the cycle drop the message, as in RabbitMQ. `x-death` has at most one entry per (queue, reason) pair and a fixed maximum size. | tests: a cycle of exchanges; queue A dead-lettering to itself through expiry |
| I7 | **Configuration is validated completely before the listener opens.** That covers types, ranges, consistency between fields, and pool sizes against system limits (ADR 0013). Startup refuses to proceed on any error and names the field. A `check-config` command runs the same validation without starting. | property test: any configuration input either fails cleanly or yields a configuration that starts |
| I8 | **Database rows are input.** Topology, definitions, policies and messages loaded from the database are validated against this instance's limits and schema version. An invalid row is an operating error confined to that object (for example the queue is unavailable, with a clear log entry), not a panic and not a silent truncation. | test: simulation writes oversized, malformed and newer-version rows into the database |
| I9 | **Limits reject, never truncate.** Exceeding any limit gives a defined protocol error (`406`/`506`, `amqp:resource-limit-exceeded`, `frame-size-too-small`, …). Values are never shortened or dropped silently. | a test per limit |
| I10 | **Authentication failures are cheap and uniform.** Failed SASL attempts cost the same time whether or not the user exists. They are delayed, and limited per source address. Nothing is deserialized before authentication except the SASL exchange itself. | timing test; brute-force test is rate-limited |
| I11 | **OS responses are input too.** Every syscall result, including unexpected `errno` values from `accept`, `recv`, `send` and `epoll_wait`, is handled explicitly. An unknown error closes the affected socket; it never ends the process ([ADR 0013](0013-operations-and-linux-runtime.md)). | syscall fault injection |

## Consequences

- Malformed or malicious clients can at most get their own connection
  closed, before authentication and after it.
- Codecs are written iteratively with explicit bounds, which makes them more
  verbose than straightforward recursive parsers.
- Rows written by another broker version are handled carefully. This is the
  basis for rolling upgrades ([ADR 0013](0013-operations-and-linux-runtime.md)).
- Fuzzing is a permanent CI job, not a one-off campaign.

## Open questions

- Default maximum nesting depth (RabbitMQ has no documented limit; a small
  value such as 16 is likely enough for real clients, which the conformance
  suites from ADR 0004 will show).
- Which regex crate meets I5 without allocating after the pattern is
  compiled, or whether permission patterns are compiled into our own
  automaton.
