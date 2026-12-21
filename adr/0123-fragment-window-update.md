# ADR 0123 – Request session state for stalled AMQP 1.0 transfers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

A receiver can report [Received](0084-unsettled-deliveries.md) after
using the last frame in its session window. With more fragments pending,
ask the receiver to send its current window. Use a session-level
[Flow with echo](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-flow)
and no handle. Preserve both directional frame limits from Open.

Only request state for a valid unsettled Received range containing a
partial, unsettled delivery on an active link of this session. Scan at
most the configured link slots. Emit at most one request per continuous
zero-window interval, even across links. Mark the request sent only
after successful encoding. A Flow that restores usable session credit
allows a later request. Reply to peer echo requests without setting echo.

Progress grants no session window or link credit, releases no claim and
does not extend the delivery deadline. The peer may ignore the request.
The existing partial transfer timeout still closes the link in that case.

## Verification

Generate serial ranges including wraparound, unrelated progress and
short output buffers. Exercise consecutive stalls and progress on a
completed delivery. Check the request, duplicate suppression, database
lease and final settlement over TCP. If the receiver keeps its window
closed, verify timeout, Detach and redelivery. Include the exchange in
the transport fuzz corpus and instruction benchmarks.
