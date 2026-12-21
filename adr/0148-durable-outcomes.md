# ADR 0148 – Durable AMQP 1.0 publisher outcomes

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [queue](0146-durable-targets.md) and [exchange](0147-durable-exchanges.md)
publishers to [terminus durability level 2](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-terminus-durability).
Require receiver settle mode second, sender mode unsettled or mixed,
expiry never and timeout zero. Use the same lease and authorization rules.
The first settings byte distinguishes level 2 from configuration-only links.
See [ADR 0149](0149-transactional-outcomes.md) for the subsequent extension
to transactional transfers on level 2 links.

Stop older listeners before migration. Schema 70 adds a byte string to
each target, empty for existing configurations. Store at most eight
records of one length byte, zero to 32 bytes of tag and one outcome
byte (Accepted or Released). Retain neither bodies nor session delivery
IDs. Serialize the pending tag last with a zero placeholder. Check the
lease and fill that byte from the routed and accepted results in the
same transaction as the queue or graph append. A definite rollback or
failed routing lookup can report Released after a separate committed
checkpoint. An unknown append result cannot report either outcome.

During Attach, retain a complete peer map in the existing publisher
window. After the lease acquisition commits, validate the stored tags,
widths and states and return matching outcomes in peer order. Reject
conflicts and require a map when stored outcomes exist. Omission of
individual tags retires them. Check the response against the negotiated
frame size. A new connection arms a fresh 30-second settlement deadline.
Resume using [the existing replay rules](0143-unsettled-publishers.md).
The sender must use resume for an outstanding delivery. A fresh publish
after retiring a tag is a new delivery.

Checkpoint retirement under the current lease before returning the
affected Attach, Disposition or credit. Use the bounded link cleanup
scan and existing database deadlines. Preserve the link and its lease
after a successful checkpoint. Close the connection on failed checkpoint
commit to avoid exposing uncommitted credit. A closing Detach forgets the
configuration and its outcomes. A broken connection leaves them in place.

## Verification

Kill the broker after observing a queue append from a separate session
without reading the disposition. Reconnect and verify one delivery.
Change exchange bindings while disconnected and recover a previous
Released outcome. Test binary and empty tags, replay, tag reuse, scope
conflicts, pruning, settlement across links, wraparound, deferred commit
errors and migration from 69. Generate valid and corrupt recovery rows
and complete maps. Replay the eight-slot window in the AMQP 1.0 fuzzer
and instruction benchmark.
