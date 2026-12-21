# ADR 0032 – Alternate exchanges

- **Status** Proposed
- **Date** 2026-12-20

## Context

An exchange can forward messages that match none of its bindings to a
named fallback. The original publisher observes the combined routing
result. See [RabbitMQ alternate exchanges](https://www.rabbitmq.com/docs/ae)
and [the per-exchange routing algorithm](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_exchange.erl).

## Decision

Accept one `alternate-exchange` long string on Exchange.Declare. Validate
a nonempty UTF-8 name of at most 255 bytes without NUL. Schema 16 stores
the name bytes in exchange arguments. Empty arguments retain their prior
meaning. Active redeclaration checks the name for equality. The alternate
may be declared later, deleted, internal, or itself have an alternate.

Resolve the alternate in the same snapshot as the source bindings.
After scanning all batches for one source, enqueue its alternate only
if no queue or exchange binding matched. A matching edge to a previously
visited exchange counts. The FIFO in ADR 0017 bounds both normal and
alternate paths together. All paths use the original keys, headers,
message and publisher exchange. The final set of queues determines the
mandatory return or AMQP 1.0 disposition after commit.

A missing alternate ends that branch. When creating an exchange, increment
the revisions of sources naming it under the vhost lock. This invalidates
snapshots that saw a missing alternate. An indexed lookup finds those
sources. Deletion of a visited alternate invalidates its own identity in
the final revision array. Concurrent changes can therefore cause a retry
by the publisher without committing a partial route.

## Consequences

The database returns one additional bigint per lookup. A fallback shares
the existing FIFO capacity and query deadline. This decision covers named
targets through declaration arguments. Policy configuration and warnings
for missing targets remain pending.

## Verification

The generated graph model derives effective edges before computing
transitive closure. The protocol tests cover continuation consistency,
capacity, duplicate arguments and truncated frames. Pika, Proton and
PostgreSQL tests exercise cycles, local matches, fallback chains, target
recreation, restart, stale snapshots and mandatory returns.
