# ADR 0054 – Local random exchanges and exchange metadata

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement the [local random exchange](https://www.rabbitmq.com/docs/local-random-exchange)
for a single logical broker. All classic queues on the same PostgreSQL
vhost are local, including those accessible through another listener.
There is no listener affinity. Following the
[upstream binding rules](https://github.com/rabbitmq/rabbitmq-server/blob/v4.3.0/deps/rabbit/src/rabbit_exchange_type_local_random.erl),
accept only classic queue destinations with empty binding keys.

Select one binding in the database lookup snapshot using PostgreSQL
random ordering. Bound the candidate set to the configured binding cap
plus one. Check overflow and invalid destinations before using the result.
A publish key never changes this choice. The ordinary graph traversal
validates the source revision at commit and resolves the alternate when
no destination exists. The core receives an explicit destination and
remains deterministic.

Schema 33 adds the exchange kind and a separate metadata column. Preserve
opaque x-prefixed extensions in sorted top-level field order, subject to
the existing 2048-byte table and 256-field bounds. Check equality on
redeclaration. These fields enable no plugin behavior. Continue storing
the alternate name separately for indexed graph resolution. Existing
exchanges start with empty metadata. Stop old listeners before migration.

## Verification

Property tests vary argument order, typed values, duplicates and output
capacity. The PostgreSQL fuzz target and benchmark cover canonicalization.
Pika tests exercise restart, conflict, invalid destinations, missing routes,
fallback, removal and exactly one copy per publish across two candidates.
They make no statistical assumptions about a short sample.
