# ADR 0158 – Durable AMQP 1.0 work-queue deliveries

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [level 2 receiver recovery](0152-durable-stream-windows.md) to
classic, priority and quorum queues. Keep the same authentication,
permissions, queue identity, expiry, settlement modes, configuration
equality, eight-delivery window and per-host source limit. Stop older
listeners before migrating to schema 75.

Use the positive PostgreSQL delivery ID in eight big-endian bytes as
the AMQP delivery tag. The existing noncycling delivery sequence assigns
a fresh ID on every new claim, including a return. A replay preserves it.
Use the existing storage result field for the tag and distinguish work
queues during registration. Never synthesize a stream offset annotation
on a work delivery.

## Disconnect and takeover

Record the source owner and subscription token on the outstanding row
in the pull transaction. Removing a subscription or recovering an
expired lease parks committed claims under the dispatch lock. Clear the
receiver, settlement tag, epoch and deadlines, then remove the claim
from live lease accounting. Preserve the non-null delivery ID, edited
properties, priority, retry counters, live bytes and log partition pin.
Parked claims do not compete for delivery, expire as ready messages,
or prevent another dispatcher from taking the queue. Purge leaves them
intact. They can pin log segments until recovery or source removal.

Revalidate identity and acquire a fresh subscription before restoring
at most eight rows in delivery ID order. A competing live owner blocks
replacement. Reserve the queue's lease capacity and the listener's
unacknowledged capacity before sending Attach. Roll back registration
on dispatch contention or insufficient queue capacity. Install a fresh
receiver, local settlement tags, dispatch epoch and deadlines using
the current queue timeout. An old receiver can no longer settle them.

Require fresh credit. Process terminal outcomes before payload replay.
Replay a null or [Received](0157-received-recovery.md) state with resume
set. Send a delivery missing from the peer's map with resume clear.
Settlement deletes or requeues only the claimed row. The original
[commit boundary](0003-acknowledge-only-committed-state.md) applies to
Attach, Transfer and every settlement response.

Closing Detach removes the configuration before normal cleanup.
Deleting an offline account returns parked messages to the queue.
Deleting the queue removes all of its outstanding records.

## Transactions

Treat transactional acquisitions as provisional. Abort returns them
through ordinary settlement. On commit verify the number still awaiting
outcomes after staged settlements, then clear the provisional flag in
the same discharge transaction. A lost lease or missing claim fails
discharge. During takeover recover abandoned acquisitions through the
ordinary failure and dead-letter rules. Only committed deliveries can
resume with their original tags.

## Verification

Compare randomized out-of-order settlement and rolled-back takeovers
against a delivery ID model. Test schema upgrade, repeated migration,
dispatch contention, lost leases, source removal, purge and mixed
provisional and committed claims. Check process death before reading
eight quorum transfers, stale cleanup, priority replay after a deferred
commit error, terminal outcomes, timeouts, transactions and restart
with a competing Basic consumer. Generate malformed windows, fuzz both
the database row and wire exchange, and benchmark an eight-tag restore.
