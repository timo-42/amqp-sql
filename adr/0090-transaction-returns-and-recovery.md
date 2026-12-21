# ADR 0090 – Transactional returns and delivery recovery

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend [ADR 0038](0038-channel-transactions.md) for AMQP 0-9-1.
Keep the queue identities captured at Basic.Publish. At commit, lock
surviving default-exchange targets in queue ID order within the active
vhost. A deleted queue loses its copy. A new queue with the same name
cannot receive that copy. Keep the revision checks for named exchanges
and the existing AMQP 1.0 discharge rules. Rejection by a full queue
still aborts the transaction.

Each mandatory publish with no surviving route marks one bit in the
32-command commit result. Direct reply addresses retain their existing
routing semantics. Once the database commit is certain, emit Basic.Return
in command order before Tx.Commit-Ok. Read exchange, key, properties and
body from the original binary Bind parameters in the retained batch slot.
Each lookup traverses at most 32 command headers. Content frames use the
negotiated size and the existing write deadline. Rollback and failed commits
discard the batch without emitting returns.

Schema 48 lets Basic.Recover and Basic.Recover-Async requeue only deliveries
outside staged settlements. The same signed boundaries drive the database
and local consumer credit checks. A positive tag reserves one delivery.
A negative boundary reserves all tags through its magnitude, including
the delivery ceiling captured by a tag-zero multiple acknowledgment.
Reserved live and retired rows still participate in deadline selection.
Rollback makes those deliveries eligible for a subsequent recovery.

## Verification

Exercise mixed acknowledgment and publish batches, fragmented returns,
queue recreation, failed commits and rollback with PostgreSQL wire tests.
The Java Routing, Transactions and InvalidAcksTx suites cover client-visible
ordering and recovery. Property tests, fuzz targets and instruction benchmarks
exercise batch reads, reservation arrays and retained consumer credit.
