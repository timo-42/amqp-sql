# ADR 0081 – Foreign AMQP transaction IDs

- **Status** Proposed
- **Date** 2026-12-20

## Decision

An AMQP transaction ID is opaque binary. The local coordinator issues
exactly eight bytes. Accept other binary lengths as unknown IDs and
keep rejecting nonbinary values as malformed. Map foreign lengths to
the impossible token u64::MAX. Its low 32 bits would name index
u32::MAX, outside every slab because capacity cannot exceed u32::MAX.
Compare tokens only against the active reservation on this connection.

Use the existing unknown-id error paths for transactional transfers,
dispositions and discharges. No foreign ID may complete a transaction.

## Verification

Vary lengths and wire types, fuzz and benchmark a short discharge,
and attempt empty, truncated and extended identifiers before successfully
discharging the original transaction through PostgreSQL.
