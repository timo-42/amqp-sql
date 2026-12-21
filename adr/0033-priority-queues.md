# ADR 0033 – Classic message priorities

- **Status** Proposed
- **Date** 2026-12-20

## Context

A publisher can route one message to ordinary and priority queues with
different maxima. The message properties must survive fanout and
redelivery. ADR 0010 P1 and P4 require immutable partitioned storage
and a separate cursor for each priority level.

## Decision

Accept one integer `x-max-priority` from 1 through 255 on Queue.Declare.
Encode it as a two-byte suffix to the existing declaration arguments.
Keep the original Basic priority byte and the value translated from
the AMQP 1.0 header. The effective level for each append is the smaller
of the declared maximum and that byte, with zero for an absent property.
Ordinary queues retain their existing FIFO cursor.

Follow [classic priority queues](https://www.rabbitmq.com/docs/priority)
by draining a finite delivery cycle from high to low, FIFO within each
level. The first claim fixes the cycle's upper sequence under the
dispatch lock. New appends wait for the next cycle, so an uninterrupted
stream of new high-priority messages cannot starve the current batch.
A rollback restores both the boundary and the cursors. Returned messages
keep their effective level and original sequence. They precede fresh
messages of the same level.

Schema 17 caches the first unread sequence of each level in a nullable
dispatch array. The highest nonempty eligible level competes with the
highest eligible return. Claim, expiry and overflow trimming share this
selection. Advance an unread head by an indexed seek on queue, level and
sequence. On purge clear the array and discard returns, retaining active
leases. Reclamation checks each message against its own level's unread
head and independently checks the outstanding delivery table.

## Consequences

The array has at most 256 bigint entries. Returned metadata remains
bounded by the outstanding delivery limit. The priority index covers
only priority messages. On upgrade, build local indexes for the writable
range and the prepared ranges ahead of it. Earlier ranges contain only
FIFO messages. The migration accepts up to 64 writable and prepared
ranges, well above the normal one-range lookahead. New partitions inherit
the index automatically.

Limits evict from the current delivery head even if it is high priority.
TTL removal is head-based as in ADR 0026. An expired message behind a
live head can still count toward queue limits.

## Verification

A deterministic randomized model compares mixed publications and claims
with sorted batches. Storage tests cover takeover, rollback, returns,
expiry, eviction, partition pins and index inheritance. Pika and Proton
tests cover restart, named and direct targets, fanout to different queue
maxima, original properties, push, pull and purge. Property tests,
benchmarks and fuzz seeds cover declaration and scheduling fields.
