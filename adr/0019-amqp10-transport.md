# ADR 0019 – AMQP 1.0 connection and session negotiation

- **Status** Proposed
- **Date** 2026-12-20

## Context

Both AMQP versions share the listener and startup pools. The initial
header selects the transport for the life of a connection. Authentication
and virtual host access should use the same policy for both versions.

## Decision

Require SASL before the AMQP 1.0 header. The first implementation offers
PLAIN. Credentials borrow a single frame, use the common login check and
are cleared from the input buffer after use. Guest access is restricted
to explicit loopback test mode. No other access is granted yet.

Use the [OASIS transport specification](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html)
and [SASL layer](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-security-v1.0-os.html).
Read the fixed eight-byte prefix before accepting the rest of a frame.
Cap frames at 512 bytes until Open. Validate compound fields using a
16-entry iterative stack. Empty frames before Open do not extend the
absolute handshake deadline. Advertise a 30-second idle timeout and
enforce a 60-second inbound silence limit. Schedule empty frames after
half the peer's advertised timeout when nonzero. Decline timeouts under
500 ms to leave room for the 100 ms timer bucket.

Each connection has max_sessions_per_connection session slots. Track
the peer's incoming channel separately from the local channel and limit
local allocation to the peer's channel-max. Begin records the initial
transfer id, peer windows and handle maximum. End frees the slot. The
initial local windows are one frame each. See [ADR 0020](0020-amqp10-publishing.md)
for queue publishers. Unsupported performatives cause a Close with
amqp:not-implemented.

## Verification

The common handshake through Open costs four writes and 94 bytes,
including both headers. The transport model tests validate frame bounds,
maximum-size Open, nested metadata, session mapping and reuse. CI runs
the Proton client and raw frame checks, the amqp10 fuzz target and
instruction-count benchmarks for typical and maximum-size negotiation.
