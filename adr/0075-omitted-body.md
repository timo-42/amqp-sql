# ADR 0075 – AMQP 1.0 omitted message body

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend ADR 0061 to accept a message ending after valid header or property
sections. Proton uses this representation for null. A transfer with no
message sections still fails decoding.

Store the existing typed-body marker with a zero-length suffix. On AMQP
1.0 delivery emit an AMQP Value containing null. An unmarked empty payload
continues to produce an empty Data section. No schema change is required.

## Verification

Vary durability and message ID in the protocol round trip. Exercise both
empty forms through PostgreSQL and include omitted bodies in the AMQP 1.0
fuzz corpus and decoder benchmark.
