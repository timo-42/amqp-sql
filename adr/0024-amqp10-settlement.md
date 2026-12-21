# ADR 0024 – Settlement on AMQP 1.0 queue sources

- **Status** Proposed
- **Date** 2026-12-20

## Context

A receiver can request at-most-once delivery. Removing the message on
the first pull risks losing a message whose metadata cannot be converted
or whose encoded size exceeds the receiver's limit. Waiting for the last
frame to be written allows a crash to redeliver a settled message.

## Decision

Follow the [AMQP settlement modes](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-sender-settle-mode).
Select settled when explicitly requested and unsettled for mixed or
unsettled. Echo the receiver's settlement mode on the source link.

For settled transfers, start with the same bounded manual claim as in
[ADR 0021](0021-amqp10-consumers.md). Check conversion and encoded size
before submitting the settlement. A failure at this stage cancels the link
and requeues the original claim. Only a committed removal of one claim
permits the first Transfer. Return outstanding capacity on commit. Keep
the message buffer and original delivery deadline until the last frame
is encoded. Failure after removal may lose the message, as permitted by
at-most-once delivery.

Mark the first Transfer settled. Continuations inherit settlement.
Ignore settled deliveries when matching disposition ranges, including
while a fragmented transfer is in progress. Consume one credit per
delivery and one session window slot per frame. Release the delivery ID
on the final frame without waiting for a peer disposition.

With receiver settle mode second on an unsettled delivery, the receiver
sends an unsettled disposition. Reject premature receiver settlement.
Reply with a settled sender disposition after each affected claim in
the range has committed. A failed settlement cancels the affected link.

[ADR 0084](0084-unsettled-deliveries.md) extends settlement to multiple
independent claims per link.

## Verification

The transport model checks credit reuse, delivery IDs, frame size,
session windows, peer message limits and settlement negotiation. Fuzz
seeds cover both modes. The outbound benchmark includes the metadata
check and a fragmented settled transfer. PostgreSQL tests exercise
Proton at-most-once, disconnect during fragmentation, metadata rejection,
deferred rollback and two-link disposition ranges under both receiver
settlement modes.
