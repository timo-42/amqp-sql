# ADR 0050 – Quorum queue semantics

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use PostgreSQL transactions for both queue types, as specified by
[ADR 0001](0001-amqp-broker-backed-by-sql.md). Selecting quorum changes
delivery behavior. It creates no Raft group and provides no additional
replication beyond the configured PostgreSQL deployment.

Schema 32 records the type on the dispatch row. Existing queues and
declarations without a type are classic. Active redeclaration must agree
on type. A passive probe can inspect either. Follow the
[RabbitMQ 4.3 declaration checks](https://raw.githubusercontent.com/rabbitmq/rabbitmq-server/v4.3.0/deps/rabbit/src/rabbit_quorum_queue.erl)
for durability, exclusivity and automatic deletion. Require a client
supplied name and reject reject-publish-dlx. Reject Basic.Consume when
global prefetch is active on the channel.

Use the [RabbitMQ quorum queue](https://www.rabbitmq.com/docs/quorum-queues)
priority range and default delivery limit. Both wire protocols use the
same dispatch state. The default failure budget is 20. Explicit limits,
including -1 for unlimited retries, follow
[ADR 0034](0034-delivery-limits.md).

Schedule fresh messages in 32 FIFO levels. An absent priority uses 4.
Clamp higher priorities to 31 for scheduling and retain the original
property. Ignore a valid x-max-priority. Choose the highest ready level
on every claim. A continuous supply of high priority work can starve
lower levels.

Serve returns before fresh messages in order of return. A trigger assigns
a sequence number when a delivery becomes ready again, including during
lease recovery. Concurrent returns serialize under the dispatch lock.
For a bulk return, the trigger execution order breaks ties. The sequence
cannot cycle and gaps after rollback are harmless.

The expiry worker checks at most 32 fresh heads and the first return
per selection. A message behind another in the same FIFO can expire
before its predecessor and waits for its turn to be removed. Compute
remaining lifetime from the selected message because the earliest
deadline may belong to another level.

## Verification

The PostgreSQL model checks claims, returns and rollback against an
independent scheduler. Storage tests cover per-level expiration and
migration with a pending message. Pika and Proton exercise shared queues,
mixed fanout, rejection, restart and delivery limits. Declaration
properties, the postgres fuzz target and the quorum_queue benchmark
cover the wire adapter.
