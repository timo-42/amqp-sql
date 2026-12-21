# ADR 0018 – Headers exchange predicates

- **Status** Proposed
- **Date** 2026-12-20

## Context

Header bindings use typed AMQP field tables. Binding arguments contribute
to identity, so changing the order of the top-level keys must preserve an
existing binding. Messages can pass through several exchanges and must
retain their original property bytes, including trace context.

## Decision

Store the binding table payload in the existing arguments column, sorted
by top-level field name. Reject duplicate names and invalid match modes.
Keep nested values in wire order. The binding key still contributes to
identity. A headers source uses the argument payload as its matching
predicate. Other exchange kinds still use the binding key.

Use the [RabbitMQ match modes](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_exchange_type_headers.erl).
The default is `all`. A void predicate requires presence. The `with-x`
modes include extension fields, excluding the match selector itself.
Compare integers by value across integer widths. Compare other values by
encoded type and payload. This leaves nested table order significant.

For each database slot reserve a sorted index of 256 top-level header
offsets. Build it on the first headers exchange reached by a publish and
reuse it for the rest of the walk. Offsets refer to immutable properties
in the publisher's message slot. Each lookup uses at most nine comparisons.
Reject excess fields when indexing. Preserve the existing iterative
16-level limit for nested tables and arrays.

Limit a binding table payload to 2,048 bytes to leave room for the key,
identities and tuple overhead in the PostgreSQL unique index on standard
8 KiB pages. Each snapshot record needs at most 2,058 bytes including its
destination and length. Size each database receive buffer for max_bindings
plus one overflow record. At the development defaults of 16 sessions and
16,384 bindings this reserves about 515 MiB of virtual address space for
snapshot records, up from about 66 MiB. The existing per-turn budget of
eight bindings and the original publish deadline remain in effect.

## Verification

Compare generated predicates with a map model and test index boundaries,
malformed data, integer widths and duplicate names. Exercise the publish
and PostgreSQL fuzz targets and the ordinary and full-index benchmarks.
Pika exercises all four modes, ordered and reordered arguments, restarts,
rollback at commit, nested values, overlapping graph paths and trace
context preservation.
