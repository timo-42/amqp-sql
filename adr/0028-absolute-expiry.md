# ADR 0028 – Absolute message expiry

- **Status** Proposed
- **Date** 2026-12-20

## Context

The [AMQP 1.0 properties section](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-properties)
can specify an absolute expiry timestamp. The header may also carry a
relative TTL. Each destination can have a different queue TTL. A relative
duration loses the original timestamp and would depend on the clock at
the point of conversion.

## Decision

Decode the signed timestamp in milliseconds when the transfer is complete.
Treat pre-epoch values as immediately expired. Reject values above
2^53 − 1 milliseconds, the same bound used for durations in ADR 0026.
Keep omission distinct from the Unix epoch. Carry the timestamp alongside
the Basic property block through queue and exchange publishing. This keeps
it out of header predicates and avoids conflicts with application headers.

Schema 13 adds a nullable original timestamp to each stored copy. Derive
its PostgreSQL deadline from the Unix epoch using fixed 24-hour periods
and an integer millisecond remainder. Compare that deadline with the
relative deadlines at append. Persist the earliest one for the existing
head expiry, accounting and recovery logic. Existing rows retain their
deadlines. Requeue never recomputes them.

For AMQP 1.0 delivery, return the original absolute timestamp in the
properties section and the remaining effective TTL in the header. Freeze
both at claim through the last transfer fragment. Basic deliveries preserve
the original relative expiration when supplied. Basic has no corresponding
absolute field, so the timestamp stays in storage on a Basic requeue.

## Verification

The protocol tests exercise the timestamp domain, wrong types, truncation
and round trips with independent lifetimes. Storage tests check rollback,
the upper bound and precision in a time zone observing daylight saving.
Proton and Pika tests cover expired input, shared link reuse, requeue,
exchange graphs, queue limits, fragmented transfers and broker restart.
