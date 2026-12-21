# ADR 0151 – Replay unsettled receiver payloads

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0157](0157-received-recovery.md) extends receiver recovery to
partial unsettled deliveries and Received states on Attach.

Extend [receiver suspension](0085-receiver-suspension.md) and
[terminal recovery](0150-receiver-terminal-resume.md) to a receiver that
returns a null state for a delivery. Follow
[AMQP transport §2.6.13](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-resuming-deliveries).
Keep the original four-byte tag separately from the session ID in
each of the eight slots. After successful reattachment prior IDs no
longer match dispositions. Process terminal states first, then replay
null states in slot order before starting fresh deliveries.

A replay spends link credit and session window but retains its existing
claim and deadline. Wait for a message slot under the normal scheduler.
Read one record under the active virtual host, subscription, receiver and
database delivery tag. For a work queue check dispatch ownership, epoch
and lease. Use the outstanding copy's edited properties when present.
Recompute remaining TTL without extending expiry. For a stream keep the
claimed offset with the local claim and verify both the retired tag and
the exact returned offset. If retention removed the record, detach the
link. Do not advance the subscription position on a replay.

Use the existing PostgreSQL delivery decoder and commit boundary. Send
the original tag with a fresh session ID and resume set on the first
frame. Only after successfully encoding it replace the session ID in
the slot. Preserve [early settlement](0133-early-dispositions.md) for
later fragments. Keep the highest issued database tag across all replays.
If a pending resume expires, close the link instead of sending a
disposition against a detached ID. Reject a replay if a transaction
controls the claim or the buffered payload belongs to another slot.

This requires no migration. Recovery is scoped to the original live
session. A disconnect still uses claim recovery or stream checkpoints.

## Verification

Generate map order, count, serial rollover and insufficient frame space.
Measure the eight-slot replay and run the transport fuzzer on the same
exchange. Exercise repeated reattachment, stale acknowledgments, mixed
outcomes, full windows, early settlement, timeout during a fragment,
stream position and retention over TCP with PostgreSQL.

The disabled Broker-J case
`resumeReceivingLinkOneUnsettledWithNoOutcome` receives the resumed
payload but its final disposition defaults to ID zero. A separate
diagnostic run using `dispositionFirstFromLatestDelivery()` passes.
The wire tests verify both behaviors, including that a stale range
cannot remove a claim. Keep the upstream test selection unchanged.
