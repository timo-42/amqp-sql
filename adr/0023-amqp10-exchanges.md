# ADR 0023 – AMQP 1.0 named exchange targets

- **Status** Proposed
- **Date** 2026-12-20

## Context

A Proton publisher must use the same bindings, queue limits and transaction
as a Basic publisher. The graph walk can span several database requests.
The source exchange can disappear or be recreated while the link is open.

## Decision

Accept sender targets `/exchanges/{name}/{key}` and `/exchanges/{name}`.
Decode each address component once after splitting on literal slashes.
Require a nonempty exchange name. Check the name against the current
vhost and exclude internal exchanges before granting credit. Pin the
exchange ID and compare it with the first graph snapshot on every publish.
[ADR 0017](0017-exchange-routing.md) covers the final revision checks.

Follow [ADR 0001](0001-amqp-broker-backed-by-sql.md) for a missing key.
Use the message subject, or an empty key if absent. An explicit key,
including an empty final path segment, takes precedence. Store the
effective key. The original subject has no separate field in the current
Basic representation. Each link has 255 bytes for the effective key.

Reserve one shared message slot even for a single transfer to an exchange.
Move the binary body within this slot to make room for converted properties.
Hand the reservation from the link to the connection's link-indexed channel
state until graph routing and commit finish. A disconnected client releases
the slot. The database job checks its generation before reading it again.

Return Accepted only for a committed append with at least one destination.
Release an unroutable delivery and restore credit. Also release a failed
lookup or definite rollback. Detach when the pinned exchange disappears.
Leave unknown commit outcomes unsettled.

## Verification

The transport model checks address parsing, subject precedence, arbitrary
fragment splits and slot ownership. The AMQP 1.0 fuzz corpus and benchmark
include exchange transfers. PostgreSQL tests use Proton and Pika across
a cyclic graph, duplicate routes, stale exchange IDs, header predicates,
unroutable sends, deferred commit failure and retry.
