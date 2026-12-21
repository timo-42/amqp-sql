# ADR 0135 – Transactional acquisition of queue deliveries

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [local transactions](0039-local-transactions.md) with
[AMQP 1.0 transactional acquisition](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transactions-v1.0-os.html#section-transactional-acquisition)
on unsettled queue receivers. Validate the top-level Flow property
`txn-id` against the connection's active grant before pumping credit.
Echo it alongside any consumer activity property. Send the ID in
transactional-state on the first Transfer and mark the corresponding
[claim](0133-early-dispositions.md) as acquired. One active transaction
per connection makes a flag per claim sufficient.

Reserve rollback space for acquired claims and other deliveries settled
by the controller in this transaction. Pause new acquisitions when the
fixed PostgreSQL settlement batch is full. Keep processing dispositions
and coordinator commands. If a disposition exceeds the settlement batch
or the remaining rollback space, detach every receiver covered by the
range, restore its leases and force rollback. This also covers a range
whose first entries fit in the batch. An outcome before discharge must
use the same transaction. Clear the acquisition ID at discharge and preserve credit.

On commit, retire enlisted deliveries and keep acquisitions without
outcomes available for later settlement. On rollback, including loss of
the coordinator, requeue acquisitions and report Released for unsettled
complete deliveries after commit. Abort an unfinished delivery with a
final Transfer. If the session window is closed, detach that link with
a rollback error so its remaining fragments cannot escape after discharge.

## Verification

Exercise Flow map widths, property scope, activity, fragmented transfers
and rollback windows in protocol tests. Replay transactional credit and
disposition in the AMQP 1.0 fuzzer and instruction benchmark. PostgreSQL
tests cover discharge with and without outcomes, controller loss, foreign
IDs, invalid settlement, exhausted rollback space and closed windows.
Run the upstream Qpid Broker-J transactional acquisition cases.
