# ADR 0091 – Forward a committed rejection before the next request

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend [dead-letter forwarding](0035-dead-letter-exchanges.md) and
[worker wakeups](0082-dead-letter-wakeup.md). A client can issue a
Basic.Get on the destination immediately after rejecting a delivery.
A timer alone cannot order that read after the forwarding transaction.

Schema 49 looks up one source sequence by receiver and delivery tag
for a nontransactional Basic.Reject or single Basic.Nack without requeue.
Use the normal settlement function. If it staged a rejection, reserve
that pointer for one second within the settlement transaction. Preserve
the subscription readiness update and the oldest outstanding deadline.

After a known commit, release consumer credit. When a message slot and
database session are available, attempt one forward for that sequence
before reading another request from the rejecting connection. Use the
existing session reserve for acknowledgments, vhost checks, routing,
lease and database deadline. The forwarding job owns a message slot and
retains a generation-checked connection handle. A closed connection cannot
wake a later user of the same slot.

Resume the connection on success or failure. A lack of capacity skips
the immediate attempt. If the broker crashes, the destination is missing
or forwarding fails, the durable pointer remains eligible for normal
retry after its lease expires. Competing attempts still serialize on
the pointer in the final transaction. Bulk and transactional settlement
continue to rely on background processing.

An idle worker checks for due pointers every 25 ms. If it finds none,
it can sweep one expired queue head batch and check once more in the
same transaction. Successful transfers schedule another poll on the next
event-loop turn. Failures and capacity shortages retain the 100 ms backoff.
The independent maintenance sweep still runs when the worker is busy.

## Verification

PostgreSQL tests cover settlement rollback, competing claims, lease
takeover, expiry discovery and replay. Wire tests alternate single
rejections and nacks followed by immediate reads. A deferred constraint
failure checks that the original delivery stays settled, the connection
continues and retry produces one destination copy.
