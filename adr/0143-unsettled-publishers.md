# ADR 0143 – Recover unsettled publisher outcomes

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [fixed publisher recovery](0142-fixed-publisher-recovery.md) to
[second-mode settlement](0108-publisher-second.md) on the same connection.
Follow [AMQP transport section 2.6.13](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html).
Keep Accepted or Released after database completion in each of the eight
existing tag slots. Drop session delivery IDs on suspension. Preserve the
original settlement deadline even across repeated suspension. Partial
messages and outstanding transactional outcomes still require closure.

When outcomes remain, require a complete unsettled map. Validate up to
eight distinct binary tags of at most 32 bytes and null or terminal
states. Refuse conflicting outcomes. Return the intersection with local
outcomes in peer order and retire omitted tags. The largest encoded map
needs 313 bytes. Refuse the link if the reply exceeds the peer frame limit.

A resumed Transfer associates a retained tag with a fresh session delivery
ID. Return the saved outcome unless the sender has settled. Ignore resumed
deliveries known only to the sender. Apply normal credit, fragment and
size bounds. Never route a replay or submit a second database operation.
A fresh publish cannot reuse a retained tag before settlement.

## Verification

Generate map widths, binary tags, outcome combinations, serial wrap and
omitted entries. Check credit exhaustion, stale dispositions and absolute
deadlines. Exercise queue recovery, exchange routing changes, fragmented
replays, clean End, conflicting maps and tag reuse against PostgreSQL.
Replay a full eight-slot recovery in the AMQP 1.0 fuzzer and instruction
benchmark.
