# ADR 0122 – Reuse the PostgreSQL routing plan

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Move the named exchange lookup in [ADR 0017](0017-exchange-routing.md)
to a PL/pgSQL function in schema 65. PostgreSQL caches its generic
plan per session. Scope the plan setting to the function and keep the
search path fixed. Use one SELECT for the exchange, alternate and
candidate bindings so all come from one snapshot. Keep the function
volatile for local random selection. Every invocation reads current
rows, including the active virtual host and revision. The caller still
validates each visited revision in the final transaction.

Separate the direct exchange equality predicate from the other exchange
kinds with mutually exclusive UNION ALL branches. This lets PostgreSQL
seek by source and routing key using the existing binding_source index.
Use ANY for multiple keys so a repeated key cannot duplicate a binding.
Apply the configured binding cap plus one after filtering, before
aggregation. Keep the existing binary row shape and overflow indicators.
This changes neither the number of database requests per vertex nor
the dead-letter lease and retry rules.

A [dead-letter claim](0035-dead-letter-exchanges.md) yields at most
one row. Declare that estimate on the PostgreSQL function. Fetch its
message metadata with a lateral lookup on the unique sequence, limited
to one row. This avoids a merge join that was walking the older log
partitions before reaching the claimed message. Keep the existing empty
result sentinel and leave message bodies in PostgreSQL.

Stop older listeners before migration. No stored binding or pending
message needs rewriting.

## Verification

Exercise migration rollback and repeated upgrade with existing bindings.
Reuse a session across key changes, a downstream lookup by ID, a
concurrent unbind, alternate creation and virtual host changes. Compare
direct snapshots against the expected records for 16,384 bindings,
including missing and repeated keys, unsupported predicates and overflow.

Measure a warm single-key lookup with EXPLAIN ANALYZE BUFFERS. Bound
shared block accesses to 96 on the integration fixture. A local run used
23. This leaves room for catalog and index variation while detecting a
full scan of the fixture on the default PostgreSQL block size.

Load 65,536 older records, then stage a dead letter in the next partition.
Run the listener's fetch statement with both a requested sequence and an
ordinary poll. Verify lease exclusion and bound the warm poll to 256
shared block accesses. The local fixture used 736 before and 62 after
the change.
