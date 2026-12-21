# ADR 0026 – Message expiry

- **Status** Proposed
- **Date** 2026-12-20

## Context

A queue can receive messages through either protocol. Fanout can put
the same message into queues with different lifetimes. Expiry must
survive a broker restart, a failed settlement and a change of owner.

## Decision

Follow [RabbitMQ message TTL](https://www.rabbitmq.com/docs/ttl) for
the shorter of a queue's `x-message-ttl` and the message's lifetime.
Accept nonnegative integer milliseconds up to 2^53 − 1 for the queue
argument and decimal digits in Basic expiration. AMQP 1.0 header
`ttl` is an unsigned 32-bit millisecond duration.

Use one PostgreSQL clock reading for all copies in a publish transaction.
Store each deadline on the immutable message row. A lease suspends
eligibility for removal. On requeue the original deadline applies.
Preserve the Basic expiration field on Basic deliveries. For an
[AMQP 1.0 header](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-header)
use the remaining time at claim rounded up to milliseconds and capped
at the maximum uint. Keep this value stable across transfer fragments.

Under the dispatch lock, examine returned messages first and then
the log after the cursor. Cache the head deadline on dispatch and
index non-null deadlines. Refresh it after overflow trimming and
any change of head. A claim, declaration or publish can expire up to
64 consecutive due heads per queue. Each maintenance pass also visits
one due queue with SKIP LOCKED. Update ready counts, byte totals,
outstanding entries and the cursor in the same transaction. Normal
partition reclamation recovers the physical space.

## Consequences

Expired entries behind a live head still count toward limits. A claim
may report empty while further due heads await cleanup. A zero TTL
expires on enqueue even with a waiting consumer. Dead-lettering remains pending.
[ADR 0028](0028-absolute-expiry.md) adds absolute expiry.

Schema 11 leaves existing rows without deadlines because earlier
versions recorded no reliable enqueue time. Basic deliveries of old
rows still validate the wire layout and preserve opaque expiration
strings. New publishes require valid decimal durations.
