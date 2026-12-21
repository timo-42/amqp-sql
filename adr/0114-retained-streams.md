# ADR 0114 – Retained stream queues and independent readers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use the [RabbitMQ stream queue contract](https://www.rabbitmq.com/docs/streams)
over AMQP. Schema 62 uses the existing immutable partitioned message log,
publisher sequence checks, routing, and transaction boundaries. A stream
declaration is named, durable, shared and permanent until deletion. Its
17-byte argument block contains an S marker and two signed big-endian
64-bit values for body bytes and age in milliseconds. Minus one means
unlimited. The length is disjoint from work queue declarations.

Allocate a zero-based offset from the locked dispatch row for each
accepted stream copy. Advance it transactionally. A rolled back insert
can consume a global partition sequence number without skipping an offset.
Index positions and arrival timestamps only on stream records. A stream
has no dispatch lease. Its ready count is the retained record count, and
its dispatch cursor covers the removed prefix. Reclamation uses the
existing cursor check and partition drop.

Use declared body-byte and arrival-age bounds. Reuse bounded drop-head
and expiry processing. Per-message expiry and work queue policies cannot
move a stream cursor. Each record forms one chunk. Age units are seconds,
minutes, hours, days, 30-day months and 365-day years. A finite broker
storage ceiling still applies when a stream has no retention limit.
Reject purge and destructive get.

## Reading

Each eligible Basic subscription owns an independent next offset, initially
the tail unless the consumer supplies an offset. Resolve numeric positions,
timestamps and relative intervals at attachment. Clamp to the available
range. If retention overtakes a reader, resume at the earliest available
record. A read commits the position and a delivery tag together. Use the
existing retired-tag ledger for acknowledgement, timeout, transaction and
channel cleanup. These tags need no claim on the message log. Ack and nack
release credit without removing a record or rewinding a reader. Replace
publisher-supplied offset headers with the committed position.

Require manual acknowledgement and positive per-consumer prefetch. Reject
global QoS, exclusive consumers and consumer priorities on streams. AMQP
1.0 management can declare and inspect streams. [ADR 0115](0115-stream-receivers.md) adds
AMQP 1.0 stream receivers. [ADR 0116](0116-stream-policies.md) adds retention policies.

## Verification

Exercise independent readers, duplicate publication, rolled back offsets,
cross-vhost access, size and time retention, restart, and a lagging reader
on another broker. Test declared intervals and position headers against
generated inputs. The PostgreSQL, consumers and publish fuzz targets and
protocol benchmarks cover the corresponding codecs.
