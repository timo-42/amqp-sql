# ADR 0138 – Contain traffic after a link error

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Apply the [AMQP 1.0 link error rules](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-link-errors)
to a link awaiting a closing Detach after an error. This supersedes
[ADR 0137](0137-publisher-delivery-tags.md) for transfers that cross an
error Detach. Accept the matching Detach. End the offending session with
`amqp:session:errant-link` if Attach, Flow or Transfer references the
failed handle, or a Disposition covers an outstanding delivery on that
link. Check the direction and session before comparing delivery IDs.
Validate the full range before returning credit or starting settlements.
Retain publisher IDs in the existing fixed slots during this interval.
The Detach handshake deadline replaces publisher settlement deadlines.
[ADR 0156](0156-refused-source-credit.md) allows one initial receiver
grant crossing a null Source.

A first Transfer with a missing or oversized tag consumes its delivery
number and triggers `amqp:invalid-field` on the link. A missing or
out-of-sequence delivery ID leaves the session sequence ambiguous.
End that session with `amqp:invalid-field`. Preserve the existing
continuation rules for fragmented messages.

Use the [session cleanup path](0080-session-flow-errors.md) for both
errors. Release partial payloads, requeue outstanding deliveries and
commit the session quota release before sending End. Keep other
sessions usable and bound the End handshake with its existing deadline.

## Verification

Generate invalid frames during reassembly on another link, including
a wrapped disposition range. Check payload release, the End deadline,
pipelined input and the surviving session. Exercise the duplicate tag
corpus through the AMQP 1.0 fuzzer and instruction benchmark. PostgreSQL
wire tests check all four frame types, requeue, session quota reuse and
the successful peer Detach path.
