# ADR 0070 – AMQP 0-9-1 framing, binding defaults and death counts

- **Status** Proposed
- **Date** 2026-12-20

## Decision

After connection.open, an invalid frame prefix or terminator ends the
connection. Send connection.close with 505 for a frame on a prohibited
channel and 501 for an unknown type, invalid size or bad end marker.
Do not wait for an invalid frame's declared payload. Use the existing
cleanup, write deadline and bounded drain from [ADR 0067](0067-amqp091-compatibility.md).
Once synchronization is lost, never dispatch another frame. Before login
or during close, drop malformed input without a second protocol exchange.

For queue.bind and queue.unbind, when both queue and key are empty,
use the channel's most recently declared queue name for both. Perform
this substitution before checking topic and resource permissions. An
explicit queue name preserves an empty binding key.

Extend [ADR 0051](0051-amqp10-management.md) to the direct count field in
each table of an x-death array. On Basic delivery and return, convert
nonnegative signed long-long counts to the lower-case tag understood by
the Java client. Keep stored history, negative counts, opaque bytes and
deeper fields unchanged. The two additional loops consume disjoint
length-delimited entries within the negotiated header size.

## Verification

The pinned Java suite exercises UnexpectedFrames, Routing and
XDeathHeaderGrowth. PostgreSQL tests check permission enforcement,
explicit and implicit binding keys and discarded data after a bad frame.
Protocol properties, fuzz seeds and benchmarks cover both the terminal
connection transition and count conversion.
