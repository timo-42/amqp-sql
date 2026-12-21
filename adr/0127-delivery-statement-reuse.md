# ADR 0127 – Reuse PostgreSQL delivery and settlement statements

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [ADR 0117](0117-publish-statement-reuse.md) to queue retrieval,
direct reply retrieval and normal consumer settlement. Remember the
identity of the last eligible static SQL string in each PostgreSQL
session. A different statement, a failed operation or a new connection
requires Parse. Each execution binds fresh parameters and waits for
its own transaction outcome. Shared SQL does not share queue identities,
delivery tags, payloads, permissions or results.

On a repeated execution, reserve at least 3072 bytes or the entire Parse
size, whichever is larger, before the retained Bind packet. Keep the range
in the session's existing fixed buffer. If the extra prefix would crowd
out parameters, encode a complete query from the beginning of the buffer.

As in ADR 0117, permit one retry after a stale statement error during
Bind followed by idle ReadyForQuery. Preserve the original deadline.
Discard retry eligibility on BindComplete, a response exceeding the
guaranteed prefix, or socket loss. An error after execution cannot
cause a repeated delivery or settlement.

## Verification

Compare fresh and reconstructed encodings over generated argument
counts, response space and tight capacities. Fuzz reconstruction and
measure delivery, settlement and fallback encodings. Invalidate the
unnamed statement at a PostgreSQL proxy for both retrieval and settlement
and check order, payloads, tags and remaining claims. Raise SQLSTATE
0A000 at deferred commit and count attempts independently of rollback.
