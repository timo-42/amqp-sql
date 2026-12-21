# ADR 0133 – Settle an outgoing delivery during fragmentation

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Follow [AMQP messaging §3.4](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-accepted)
when the receiver sends a terminal outcome before the final Transfer.
Update [ADR 0084](0084-unsettled-deliveries.md) to occupy an unsettled
slot on the first frame. Record the session delivery ID and the database
claim in corresponding slots as soon as the frame encodes successfully.
Keep the eight-slot bound. Pre-settled deliveries occupy no slot.

Route early dispositions through normal range checks, transaction
enlistment and database settlement. A range may contain both complete
and partial deliveries. Return a requested disposition after all matching
claims commit. Rollback at commit cancels the link and leaves cleanup
responsible for requeueing the claim. An already settled ID can appear
in a duplicate range without acquiring another claim.

The payload remains in the message pool until the last frame or link
cleanup. Continuation frames use the existing offset and session window,
even if the database claim has already been released. They never register
a second claim. Keep the original transfer deadline after settlement.
When it expires, cancel the stalled link and clean up only the claims
still outstanding. Request session state for Received only while the
corresponding partial delivery remains unsettled.

## Verification

Generate serial ranges across rollover, terminal outcomes, settlement
flags and fragment sizes. Check that the first frame creates one slot,
a committed outcome releases it once and the final frame leaves it free.
Exercise the transition in the transport fuzzer and instruction benchmark.
Wire tests cover overlapping complete and partial deliveries, credit
reuse, a closed window, transfer timeout, transaction commit and abort,
and a deferred PostgreSQL constraint failure.
