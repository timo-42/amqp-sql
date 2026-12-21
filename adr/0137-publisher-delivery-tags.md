# ADR 0137 – Enforce unique unsettled publisher delivery tags

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [publisher settlement](0108-publisher-second.md) with the
[AMQP 1.0 delivery tag rules](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-delivery-tag).
A publisher must supply a distinct binary tag of up to 32 bytes for
each active delivery on a link. Accept empty tags. Compare both length
and content, including zero bytes. Two links can use the same tag.

On the first Transfer check all eight settlement slots before allocating
a fragment buffer or submitting database work. Reject an oversized tag
or a collision with a held tag using a closing Detach with
`amqp:invalid-field`. Check overrides to first settlement too. Keep
the existing credit error when a peer overruns a full window.

Remember the selected free slot across fragments. A sender Disposition
may free a different slot while this delivery is incomplete. Only record
the delivery ID in the selected slot when emitting an unsettled outcome.
The existing partial state tracks the in-progress delivery. Abort,
early settlement and first-mode outcomes leave the slot free. Clearing
the ID on sender settlement permits reuse without touching the message.

A fixed link slot holds either outgoing delivery state and the source
filter name, or incoming publisher state. No tag storage is allocated
at runtime. See [ADR 0138](0138-errant-links.md) for transfers crossing
an error Detach. A Transfer in the wrong
direction detaches that link with `amqp:illegal-state` and follows normal
lease cleanup before the reply.

## Verification

Generate binary tags, prefixes, settlement overrides, wraparound,
reuse on other links and fragmented deliveries. Settle an earlier
delivery during reassembly and retry the pending tag. Replay the
duplicate and pipelined transfers in the transport fuzzer and instruction
benchmark. PostgreSQL tests check FIFO contents, recovery of a leased
message after a wrong-direction Transfer and continued use of the session.
