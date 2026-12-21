# ADR 0134 – Keep heartbeats flowing during database commits

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Apply [ADR 0006, D3 and D5](0006-bound-every-wait-and-loop.md) to
the interval between encoding a reply and committing its database work.
A connection can hold a channel or session reply in its output buffer
while a quota update commits. Cleanup can similarly hold a Detach or End.
Leaving these bytes untouched is required by [ADR 0003](0003-acknowledge-only-committed-state.md).

Track the remaining heartbeat bytes independently in the connection
slot. When a heartbeat is due on a ready connection with no queued
output, enable writable interest even during database admission,
execution or cleanup. Reconstruct the eight-byte frame on the stack
and write its remaining suffix in one nonblocking send per turn.
A short write retains writable interest even if a database completion
asks to change the socket interest. Keep any application reply behind
the heartbeat and preserve the original write deadline. Never start a
heartbeat partway through another outbound frame.

After sending the heartbeat, schedule the next one at half the negotiated
interval. Leave reading disabled while the connection awaits a commit.
Keep the inbound silence deadline independent of successful sends.
A peer that stops reading remains subject to the write deadline.

## Verification

Run the listener against a TCP socket at each possible remaining byte
count for both protocols. Queue a reply during the short write and check
the suffix, reply bytes, write deadline and next heartbeat time.
PostgreSQL wire tests delay commits for Basic Channel.Open and
Channel.Close, AMQP 1.0 Begin and End, and receiver Detach. Check that
a heartbeat arrives while another transaction still sees the old state
and the protocol reply arrives after the new state becomes visible.
