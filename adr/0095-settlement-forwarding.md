# ADR 0095 – Bounded forwarding after negative acknowledgements

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [immediate forwarding](0091-dead-letter-forwarding.md) to
nontransactional Basic.Reject and Basic.Nack, including multiple tags
and requeues. A requeue can evict a different message at a length or
byte limit. Looking up the acknowledged tags alone misses these evictions.

Schema 52 records the full staging transaction ID on each new outbox
pointer. Existing pointers remain eligible for ordinary retry. One Basic
settlement runs per implicit database transaction. Within that transaction,
use the staging ID and sequence index to reserve at most 32 newly staged
pointers in increasing sequence order. Leave excess pointers due. A failed
transaction rolls back both the settlement and reservations.

Validate the returned sequence list in the protocol crate, using the same
bound as a database batch. Store the list in the existing job response
buffer. After confirmed commit, release credit and try one pointer at a
time using the usual message pool, database admission and deadline. Each
successful forward consumes one sequence. Stop starting new attempts after
one monotonic second, a failed attempt, a disconnect or a capacity shortage.
An in-flight database job retains its original timeout. The ordinary worker
can take over after the one-second database lease. The final transaction
still locks and removes the pointer atomically with the destination append.

A missing exchange retains pending work as in ADR 0035. A subsequent read
is ordered after the immediate attempts, with no promise that all messages
have reached the destination. Basic.Recover and transaction batches keep
their existing settlement paths.

## Verification

Storage tests check upgrade with pending pointers, rollback, unrelated
transactions, reservation bounds and lease takeover. Wire tests read the
destination immediately after bulk rejection and requeue eviction. The
PostgreSQL property test, fuzz target and benchmark cover the sequence list.
