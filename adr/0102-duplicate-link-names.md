# ADR 0102 – Reject conflicting live link names within a session

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Preserve the active link if a second Attach on its session uses the same
direction and name with a different handle. Decline the new terminus
and close that handle with `amqp:resource-locked`. Keep the closing
slot until the peer detaches or the existing deadline expires. Do not
register the second consumer or look up a publisher destination.
Keep [suspended link resume](0085-receiver-suspension.md) and paired
management links with opposite directions.

Scan all occupied handles before declining a name. Handle reuse still
ends the session with `amqp:session:handle-in-use`. When even a pending
Detach cannot fit in a link slot, use End with
`amqp:resource-limit-exceeded` and clean up that session.

[AMQP 1.0 section 2.6.1](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-link-naming)
also describes stealing links. Cross-session and cross-connection link
recovery and ownership remain pending.

## Verification

Test directional name reuse, conflicting handles and exhausted slots.
On PostgreSQL verify the consumer count, original link delivery and
reuse of the rejected handle after Detach. Include a conflicting publisher
Attach in the fuzz corpus and transport benchmarks.
