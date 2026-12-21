# ADR 0171 – Preserve AMQP creation time

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend the [Basic conversion](0022-message-properties.md) and
[JMS selector mapping](0111-selector-headers.md) to retain signed AMQP
creation times at millisecond precision. Creation time is message
metadata. It never schedules a delivery or determines message expiry.

For a nonnegative value write the Basic timestamp in whole seconds.
For a fractional second also store the original millisecond count as
the signed Basic long-long header `x-amqp-creation-time`. For a time
before the Unix epoch store only the header, since the Basic timestamp
is unsigned. Whole nonnegative seconds need no extension. This adds at
most 30 table bytes and a four-byte table length if needed. Count it
against the existing field and converted property limits. Reserve the
header against incoming AMQP annotations and Modified updates.

On conversion to AMQP 1.0, accept any Basic integer width representable
as a signed 64-bit value. Pika may forward a positive signed long as
unsigned. Use a nonnegative count only when its whole seconds equal
the Basic timestamp. Use a negative count only in the absence of that
timestamp. Otherwise ignore the extension. Do not copy the header to
annotations. A Basic forwarder changing time within one second should
clear or update the header. The new name is reserved even for messages
written before migration.

Stop older listeners before migrating to schema 76. In the existing
bounded table scan, apply the same check when a predicate references
JMSTimestamp. Keep the prior zero default and behavior for Basic timestamps
outside the millisecond domain. No stored message or compiled subscription
requires rewriting. Previously truncated times cannot be recovered.

## Verification

Round-trip signed millisecond values including both i64 endpoints and
the epoch. Check insufficient buffers and conflicting annotations.
Exercise a schema 75 upgrade, repeated migration, overwritten seconds,
alternate integer tags, selectors, Proton and Pika forwarding, fragmented
delivery across restart, and independent absolute expiry. Include both
signs in the transport fuzz corpus and benchmark the fractional case.
