# ADR 0035 – Dead-letter exchanges

- **Status** Proposed
- **Date** 2026-12-20

## Context

A destination can be missing, full or rebound when a message expires
or a consumer rejects it. A broker can also lose the result of a commit.
The source transaction must leave durable evidence that forwarding is
still required. See [RabbitMQ dead-letter exchanges](https://www.rabbitmq.com/docs/dlx).

## Decision

Accept a short exchange name in `x-dead-letter-exchange`, including the
empty default exchange. An optional `x-dead-letter-routing-key` replaces
all original routing keys. Require a configured exchange for that override
and for `reject-publish-dlx`. Active redeclaration checks both values.

Schema 19 stores one pending pointer per immutable log sequence. Stage
the pointer when the source removes a message for expiry, rejection,
head eviction or a delivery limit, including during lease recovery.
For rejected publications requiring forwarding, append the body with
a negative queue identifier so no live cursor can deliver it. Pin any
partition containing a pending pointer. Deleting a source also deletes
its pending work. A purge affects only ready messages.

Limit pending entries per source to its configured outstanding delivery
capacity. A full outbox rolls the source operation back. One worker per
instance leases one due entry at a time using SKIP LOCKED. It reserves
one message slot, reads metadata and runs the normal routing algorithm
under one database deadline. Empty polls back off for 100 ms. Failed
attempts become eligible again after one second. A disconnected worker
needs no cleanup transaction.

The final transaction locks the pointer, checks exchange revisions,
copies the body inside PostgreSQL and removes the pointer. Replaying a
completed transfer finds no pointer. Rejecting any destination rolls back
the entire forward. Missing routes and oversized rewritten messages
stay pending. Internal exchanges may be dead-letter destinations.

Keep a database path of up to 16 queue names. Skip destinations already
on that path and terminate longer chains. Consumer rejection resets the
path. Client-supplied headers cannot change this decision. Compress
Basic history by queue and reason, retaining the newest 16 distinct
entries with saturating counts. Preserve visible routing keys and original
expiration in history and remove the old deadline. AMQP 1.0 receivers get
`x-opt-deaths` with symbol keys and timestamps at second precision.
TTL values above the AMQP uint domain remain in Basic history only.

## Consequences

Unavailable routes can pin storage until repaired or the source is
deleted. Operators need visibility into the pending count and oldest
entry. Cross-instance retries can reorder messages. Delivery to consumers
still follows each destination queue's normal settlement rules.

## Verification

PostgreSQL tests exercise rollback, replay, stale routing, capacity,
lease takeover, cycle suppression, unavailable destinations and segment
reclamation. Pika and Proton tests cover restart, repeated rejection,
expiry, trace context and routing keys. Generated tests, the publish
fuzz target and the Basic benchmark cover metadata rewriting.
