# ADR 0145 – Recover publishers on dynamic queues

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [dynamic lifetimes](0087-dynamic-lifetimes.md) and
[unsettled publisher recovery](0143-unsettled-publishers.md) to the
creator of a dynamic Target and secondary publishers on its address.
Keep the same link slot, database ID, generated queue name and lifetime
membership across reattachment. The new sender supplies its initial
delivery count. Require matching expiry, settlement modes and lifetime.
A creator requests a dynamic Target with no address again. A secondary
publisher repeats the original address.

Replace the suspension flag for eligibility with the same expiry enum
used for fixed targets. Echo link-detach and connection-close in the
Target, preserving the lifetime and distribution properties. Use the
complete encoded tail when budgeting the Attach and its unsettled map.

The default session-end policy expires on End. Close on link-detach
even if the peer requests suspension. With connection-close retain the
slot on clean End until reattachment, connection loss or the original
suspension or settlement deadline. Reconciliation follows ADR 0143,
including invalidation of the old session delivery IDs. Partial
transfers and provisional outcomes still prevent recovery. A closing
Detach or incompatible Attach triggers ordinary membership cleanup.
This supersedes the dynamic publisher restrictions in
[ADR 0131](0131-cross-session-links.md). No schema change is needed.

## Verification

Generate full outcome maps, maximum-size tags and variable link names
around the 512-byte peer frame boundary. Exercise End and resumed
settlement in the fuzzer and instruction benchmark. PostgreSQL tests
check queue identity, duplicate prevention, cross-session reattachment,
expiry mismatch and deletion after the last secondary link closes.
