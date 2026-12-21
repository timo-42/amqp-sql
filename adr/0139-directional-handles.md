# ADR 0139 – Directional AMQP 1.0 link handles

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Each endpoint advertises the largest handle it can receive in
[AMQP 1.0 Begin](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-begin).
Keep the peer's handle for incoming frames and a separate local handle
for outgoing frames. Advertise the full unsigned 32-bit handle range.
This updates ADR 0002 for AMQP 1.0 handles. The configured link count
limits the number of simultaneous links shared across sessions. A handle
is a label and never indexes memory. The lookup scans the configured
slots even for a sparse label such as 4294967295. An unknown handle on
Flow, Transfer or Detach ends only that session with
`amqp:session:unattached-handle`.

Mirror the peer handle when free and within its advertised range. If
that fails, allow a second pass over the fixed link pool after the lookup
in ADR 0131. Mark occupied local handles on this session in a stack bitmap
and select the lowest available number. A single word suffices for up to
64 slots or a peer maximum below 64. Otherwise 1024 words cover the
configured maximum of 65535 slots. End the session with
`amqp:resource-limit-exceeded` when no handle is available.

Keep both handles reserved during a closing handshake. Suspension releases
both numbers. Reattachment assigns a fresh pair while preserving the link's
delivery state.

## Verification

Compare generated attach and detach sequences with a per-session mapping
model. Exercise allocation across the 64-bit word boundary and check sparse
labels, including the largest possible value. PostgreSQL wire tests cover
asymmetric publisher and receiver traffic, suspension, reattachment and
redelivery after a session error. Include remapping in the AMQP 1.0 fuzz
corpus and instruction benchmarks.
