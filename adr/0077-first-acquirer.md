# ADR 0077 – AMQP 1.0 first-acquirer flag

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Preserve a true first-acquirer flag on the initial delivery. Encode it
as the Basic boolean header x-amqp-first-acquirer alongside the existing
AMQP property mappings. Absent and false both use the AMQP default.
Reserve the key against collisions with message annotations. On delivery
use the validated header index to read it and omit it from annotations.
Reject a malformed marker on conversion.

Clear the flag on redelivery, using the broker delivery count from ADR
0034. Continue rejecting nonzero incoming delivery counts. A sender
cannot change the queue's retry limit accounting with this flag.

## Verification

Vary the flag with TTL, compact and full delivery counts, message ID and
durability. Exercise AMQP 1.0 to Basic and back through PostgreSQL and
add a true flag to the decoder corpus and benchmark.
