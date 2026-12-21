# ADR 0082 – Wake the dead-letter worker after rejection

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend the empty poll delay in ADR 0035. After storage confirms a Basic
reject or negative acknowledgement without requeue, bring the next
idle dead-letter check forward to one millisecond from now if it was
scheduled later. Coalesce consecutive hints. Leave an in-flight worker
alone. A rejection may have no dead-letter target, so the existing
database lease and route checks are still authoritative.

No extra database work is required in the settlement transaction.
Retain the 100 ms fallback and the single worker per listener. A
subsequent Basic.Get may still precede forwarding.

## Verification

Check coalescing, deadline saturation and the active worker sentinel
in the listener unit tests. Run PostgreSQL dead-letter tests including
commit failure and restart, and upstream Java reject and nack cases.
