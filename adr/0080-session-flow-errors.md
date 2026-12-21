# ADR 0080 – End a session on invalid Flow

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Respond to Flow referencing an unattached handle with End carrying
`amqp:session:unattached-handle`. Follow [AMQP 1.0 §2.5.6](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-session-flow-control)
when applying a valid Flow. Copy the peer's next-outgoing-id and outgoing
window to the session before replying, including on drain and echo. Charge
the reported window for each Transfer, including continuations and transfers
crossing Detach. The peer can refresh its window locally. Delivery ids and
link credit remain independent of transfer numbers.

Accept equal or forward transfer numbers under 32-bit serial arithmetic.
A rewind or an ambiguous half-range jump triggers `amqp:session:window-violation`.
Do not apply either update. Discard partial deliveries and links for
that session only. Run ordinary rollback, consumer cleanup, requeue
and quota release before writing the End response.

Arm the existing End deadline and ignore pipelined link traffic on
that session. The matching peer End frees the session slot without
a second response or quota release. Other sessions remain usable.

## Verification

Check forward updates, wraparound, empty drain, echo and window accounting.
Generate invalid Flow frames while assembling a partial message on
one of two sessions. Check the deadline, other session, payload release
and End handshake. Run Broker-J Flow tests and verify quota reuse and
redelivery with PostgreSQL. Include unknown handles in the AMQP 1.0
fuzz corpus and benchmarks.
