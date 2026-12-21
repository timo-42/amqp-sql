# ADR 0027 – Expiry of unused queues

- **Status** Proposed
- **Date** 2026-12-20

## Context

An abandoned queue can retain messages and bindings indefinitely, even
if it never had a consumer. The queue's lifetime is independent of each
message's lifetime. Follow [RabbitMQ queue TTL](https://www.rabbitmq.com/docs/ttl)
for explicit queue arguments.

## Decision

Accept `x-expires` as a positive integer in milliseconds up to 2^53 − 1.
Store it in the canonical declaration arguments after the message TTL.
Omission keeps the previous argument encoding. Schema 12 adds a nullable
duration and deadline to the queue row. Existing queues keep both null.

Use the PostgreSQL clock for all deadlines. Creation, a successful
redeclaration (including passive inspection) and a Basic.Get, even an
empty one, start a new idle period. Publishing and binding leave it
unchanged. A subscription on either protocol clears the deadline.
Removing the last subscription starts a full idle period. If a broker
crashes this happens when maintenance collects the last abandoned
registration. Auto-delete and exclusive-owner cleanup still apply.

Index queues with a running deadline by vhost, deadline and id. Each
lease maintenance transaction considers up to 64 due identities and
deletes at most one queue. Lock the vhost before the queue, skip busy
rows and recheck the deadline by id. Call the existing queue deletion
function to remove bindings and dispatch state, advance routing
revisions and preserve late settlements.

## Consequences

Cleanup can lag the deadline during contention, outages and large
backlogs. A client can renew a queue until deletion wins the row lock.
An expired queue can contain messages. Its removal frees partition
pins through ordinary queue deletion. Policies remain pending.

The PostgreSQL tests cover rollback, concurrent renewal, abandoned
registrations and locked candidates. Client tests cover empty and
successful gets, failed redeclaration, name reuse, restart, binding
removal, late acknowledgements and cancellation across two brokers.
