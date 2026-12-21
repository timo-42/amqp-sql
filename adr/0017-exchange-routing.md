# ADR 0017 – Exchange bindings and atomic graph delivery

- **Status** Proposed
- **Date** 2026-12-20

## Context

The destination of a binding may be another exchange. Several paths can
reach one queue. A cycle must terminate even when no path reaches a queue.
PostgreSQL transactions should stay short while the broker matches keys.

## Decision

Use the original routing key at each exchange. The named publish path
reads one adjacency list per reached exchange, in breadth-first order.
Within a snapshot, positive destination ids denote queues and negative
ids denote exchanges. The database supplies sorted ids with short binding
keys. Zero and the minimum signed 64-bit value are invalid destinations.
The broker uses the core matcher for the source exchange's kind. Internal
exchanges can receive a binding but reject a direct client publish.

Keep one FIFO of exchange ids and revisions per database slot. Test for
membership before appending. The FIFO also supplies the visited set and
the revision array for the final transaction. A single exchange lookup
can take several event-loop turns. All queries share the original
database deadline. The broker fails a publish on exhausted capacity,
malformed data or a missing downstream exchange.

For a single exchange, lock and validate its revision as before. For
multiple exchanges, take a shared vhost lock and validate every visited
id and revision under that lock. Binding mutations and queue or exchange
deletion take the conflicting vhost lock. Deleting a destination also
increments the revisions of all sources that lost bindings. Deduplicate
queue ids before the atomic append. The stored exchange name is the one
the publisher used. An empty delivery set still requires a valid snapshot
before an unroutable return or positive confirmation.

## Cost and verification

In ADR 0015 B4 the server advertises the RabbitMQ extension
`exchange_exchange_bindings` in connection.start. This costs 29 bytes
(one length byte, 26 key bytes, boolean type and value) in addition to
ADR 0016 and keeps the existing eight-write budget.

One lookup per visited exchange and one final append bound the number of
database round trips by max_exchanges + 1. The visited set limits depth
to max_exchanges and each turn handles at most eight bindings. A membership
test scans at most max_exchanges ids. The graph walk consumes at most
max_bindings records in total. The two binary arrays require 40 bytes of
headers, 24 bytes per configured exchange and 12 bytes per configured
binding, plus space for encoding them in the database request.

Compare generated graph walks against transitive closure. Exercise cycles,
repeated edges, diamond paths, capacity failure and malformed snapshots
with the protocol tests, PostgreSQL fuzz target and graph benchmark.
The Pika and SQL suites verify routing after restart, stale downstream
snapshots, mandatory returns, commit failure and atomic queue limits.
