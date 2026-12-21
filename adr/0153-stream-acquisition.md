# ADR 0153 – Transactional acquisition of stream deliveries

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [transactional acquisition](0135-transactional-acquisition.md) to
[stream receivers](0115-stream-receivers.md). Use the same validated
Flow transaction ID, rollback capacity, claim deadlines and discharge
rules as work queues. Only new acquisitions receive transactional-state.
An existing claim being replayed keeps its original transaction status.
For [durable stream windows](0152-durable-stream-windows.md), preserve
the eight-byte offset tag and reserve 55 bytes for the initial Transfer
with transactional-state and resume false. A short frame buffer must
leave credit, delivery IDs and claims unchanged.

A successful discharge preserves the live cursor. Settle enlisted
claims and retain any acquisitions still awaiting an outcome. Ordinary
stream release continues to leave the cursor in place.

Stop older listeners before migrating to schema 72. On rollback of a
live acquisition use one bounded statement per acquired offset in the
existing discharge batch. Lock the subscription by owner and token,
require a live lease in the active host and remove the matching retired
claim. Move the live cursor and any durable checkpoint back to at most
that offset. The connection has one active transaction and subsequent
fresh claims on this receiver share it until discharge. Remove saved
offsets at or beyond the rewind position from the eight-entry window.
Taking the minimum over all acquired positions handles reused claim slots
in arbitrary order and preserves earlier outstanding deliveries.

A failed statement rolls back the entire batch. Report Released or
abort an unfinished Transfer only after commit. If the broker itself
dies, the normal durable recovery rules apply to uncommitted claims.
Retention still bounds what can be read. No transaction pins the log.

## Verification

Generate transaction IDs, offsets, body lengths and frame capacities.
Exercise fresh transactional transfers in the AMQP 1.0 fuzzer and
benchmark eight acquisitions. Test migration from schema 71, repeated
installation, mismatched claims, random rollback order, rollback of the
database transaction and an earlier delivery gap. Check both discharge
outcomes at all three durability levels and restart after loss of the
coordinator. Inject a deferred database error during rewind and check
that no Released or discharge success is sent before recovery.
