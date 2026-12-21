# ADR 0038 – AMQP 0-9-1 channel transactions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

A channel stays transactional from Tx.Select until close. Selecting publisher
confirms and transactions on the same channel fails with 406. Declarations,
gets and consumer registration still take effect immediately. Stage publishes,
acknowledgments, rejects and negative acknowledgments in method order.
Rollback discards staged work and leaves the original deliveries outstanding.

The first operation borrows one message slot. Limit the encoded batch to
the configured message size including SQL and routing metadata, 32 commands
and 30 seconds from the first reservation on the monotonic clock. Reject
overflow with 506. Channel cleanup and connection loss release reservations
by generation. No database session or transaction waits on the client.

Resolve routing at publish time, including mandatory returns. Keep queue
identities and exchange revisions with each operation. Reject a stale named
routing snapshot or a deleted destination at commit. A tag-zero multiple
acknowledgment records the current delivery ceiling so later deliveries
stay outstanding.

## Durability

Encode static PostgreSQL Parse, Bind and Execute messages with binary
parameters. Only the final command retains Sync. PostgreSQL commits the
whole batch as one implicit transaction. Schema 22 turns a negative
publish result into a database exception, rolling back earlier operations
and any accepted copies in other queues. Temporary publisher identities
exist only inside the batch.

Require one validated row per command, the same transaction ID throughout,
and an idle ReadyForQuery before sending Tx.Commit-Ok. A deferred failure
closes the channel. On connection loss after all rows, use the existing
transaction status check. Without the complete results, close the channel
without promising success. Only a known commit releases local delivery
credit. The broker never resubmits an uncertain batch.

## Verification

The PostgreSQL codec tests check batch capacity, Sync placement, ordering
and deferred failures. The PostgreSQL fuzz target and benchmark exercise
batch construction. Pika tests cover rollback, mixed operations, returns,
queue rejection, stale routes, prefetch, channel reuse and deferred errors.
