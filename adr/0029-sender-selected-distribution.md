# ADR 0029 – Sender-selected distribution

- **Status** Proposed
- **Date** 2026-12-20

## Context

[RabbitMQ sender-selected distribution](https://www.rabbitmq.com/docs/sender-selected)
lets a single publish use several routing keys. One queue might match
more than one key. A private key must participate in routing without
becoming part of the stored properties.

## Decision

Accept `CC` and `BCC` as case-sensitive top-level Basic arrays of long
strings. Accept up to 16 additional keys in total, each at most 255
bytes. Reject malformed, duplicated or over-budget distribution fields
with channel error 406. Repeated recipients are allowed. Keep the primary
key as the stored and delivered routing key.

During content assembly, record fixed offsets into the original header.
Move the BCC field to the front of the slot, correct the table length and
exclude the private prefix from the visible message. This keeps the body
offset stable. Queue lookup and direct binding lookup use the private
keys as query parameters. The property block used for header predicates,
append, delivery and mandatory returns excludes BCC.

Translate an AMQP 1.0 `x-cc` message annotation containing a list of
strings to CC. Convert CC back to that annotation on delivery. Reject
application properties named CC or BCC to prevent implicit routing.
Basic binary keys remain valid for direct and topic routing. Values
outside UTF-8 cannot be represented in an AMQP 1.0 string list. As for
other unsupported metadata, detach and requeue on conversion failure.

## Routing and cost

Encode up to 17 keys in one binary PostgreSQL array. Use text for queue
names and bytea for direct bindings. Invalid text names cannot match a
queue. A queue-addressed AMQP 1.0 link must still refer to its original
queue id before any copies can be delivered. Every exchange in the graph
sees all keys. For topic routing divide the eight-binding turn budget by
the number of keys, rounding down with a minimum of one binding. The
existing graph and final append deduplicate queue ids. A publication
continues to have one commit outcome.

The array occupies at most 4423 bytes including its header. Each publish
stores 16 offsets and fixed bookkeeping. The shared slot holds all key
bytes. No schema change is needed.

## Verification

Generated tests compare both field orders, the public header and the
PostgreSQL array with reference encodings. Graph tests cover yielding
and resumption. Client tests check overlapping and cyclic routes,
commit failure, stale queue identities, mandatory returns, large bodies
and cross-protocol delivery. The publish and AMQP 1.0 fuzz targets and
benchmarks cover the converters.
