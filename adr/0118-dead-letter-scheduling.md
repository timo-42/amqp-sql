# ADR 0118 – Keep dead-letter forwarding moving past missing routes

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend the background worker scheduling in [ADR 0035](0035-dead-letter-exchanges.md).
After a committed claim, PostgreSQL already defers the next attempt on
that record for one second. If routing finds a missing exchange or the
final transaction reports zero forwarded records, schedule a new poll
in 5 ms. This bounds unsuccessful forwarding to at most 200 such polls
per second per worker while allowing unrelated records to proceed.

Continue immediately after a successful forward. Retain the existing
25 ms empty poll delay and 100 ms backoff on database or resource failure.
Consume at most one message slot and one background session per worker.
Leave the reserved session for acknowledgements available. A missing
route keeps its pending pointer. The synchronous rejection path and
database deadlines remain unchanged.

## Verification

Check the delay for each result class and late transaction failures.
Stage 24 entries with missing exchanges or missing queues ahead of a
routable entry. Verify the last message reaches its destination while
all earlier pointers remain pending within their first lease period.
