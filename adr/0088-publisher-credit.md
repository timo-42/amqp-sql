# ADR 0088 – AMQP 1.0 publisher credit and session errors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [session negotiation](0019-amqp10-transport.md) and
[queue publishing](0020-amqp10-publishing.md). Advertise an incoming
session window of eight transfers and grant each publisher eight delivery
credits. Keep the outgoing window at one and grant a single request
credit on management and coordinator links. A complete window can arrive
before the first reply. Continue reading a single frame at a time and
resolving each publish before processing the next one. This requires no
new message slots. Existing resource limits still apply to each transfer.

Charge one link credit per delivery and one session slot per frame.
While a fragment is outstanding, an echo reports seven remaining
publisher credits. Refresh the session window on each intermediate
frame. Restore credit immediately on abort or pre-settled completion.
For unsettled publishes, send the disposition on resolution. Append
Flow when either the delivery count or the session transfer number
crosses a multiple of four. Both counters wrap at a multiple of four.
Interleaving cannot starve the session or an individual link. A normal
single-frame nontransactional disposition costs 26 bytes. A credit
refresh adds 36 bytes, or 40 with a nonzero next-outgoing-id.

Apply the [session error path](0080-session-flow-errors.md) to Transfer
and Detach referencing an unattached handle. End the session with
`amqp:session:handle-in-use` on Attach using an active handle in either
direction. Suspended links continue to release their handles. See the
[AMQP transport session errors](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-session-error).

## Verification

Generate serial numbers and mixed publish outcomes, fragment boundaries,
echo requests and erroneous handles with another session open. Pipeline a
window across delivery-id wrap with a deferred commit failure in the
middle. Verify dispositions, FIFO order, quota release and redelivery.
Benchmark and fuzz publisher bursts and conflicting handles. Run the
Broker-J transfer, transaction and transport tests.
