# ADR 0144 – Account for resumed transfers without reserving message buffers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [publisher recovery](0143-unsettled-publishers.md). A resumed
Transfer has either a retained terminal outcome or a tag known only to
the sender. Neither case needs a message body. Keep the existing partial
delivery record for the tag, session delivery ID and cumulative byte count.
Leave its message reservation empty. This also applies to exchange targets
where an ordinary publication always needs a routing buffer.

Check cumulative size before processing each non-aborted fragment. Keep
the normal session window, link credit, absolute deadline, abort and
settlement rules. On cleanup release only an owned reservation. Require
a reservation for exchange routing, transaction staging, fragmented
publication and management replies. Credit withholding under shared
[pool pressure](0125-publisher-pressure-credit.md) still applies.

## Verification

Generate split points, full and empty pools, exact limits, one-byte excess,
abort and timeout cases. Recover overlapping tags with all slots occupied.
Exercise eight fragmented replays in the fuzzer and instruction benchmark.
Use two incomplete replays and a fresh fragmented publication against a
two-slot PostgreSQL broker. Verify that only original publications reach
the queue. Separately transfer a string as long as the frame limit over
two frames and read it back within a smaller receiver window.
