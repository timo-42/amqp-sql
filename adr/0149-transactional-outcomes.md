# ADR 0149 – Transactional publisher recovery

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Allow [local transactions](0039-local-transactions.md) on targets with
[durable outcomes](0148-durable-outcomes.md). Before replying to a staged
unsettled transfer, commit a Released checkpoint under the current lease.
The live link keeps a provisional transactional state. If the coordinator
disappears before discharge, the staged batch is discarded and the
checkpoint already describes the result. Other checkpoints on the same
link preserve this fallback.

Reserve a fixed 274-byte Bind parameter on the first staged publication
that needs recovery per link. This consumes space in the existing bounded
batch without adding a command. At commit discharge, encode the live
window into that reservation, converting provisional outcomes to Accepted.
Take the snapshot here so early settlement, tag reuse and unrelated
publications remain visible. Encode the byte length plus one in the first
two bytes. Zero means the reservation was never filled and must fail the
transaction. An empty window uses one.

Check the target lease and generation before applying the snapshot.
Commit all snapshots together with publication and settlement in the same
PostgreSQL batch. Resolve the live windows only on a definite outcome.
After connection loss, use the stored result for each surviving tag.
A peer can send its former transactional state in the recovery map.
Validate its encoding and disregard the expired transaction identity.
Recovery cannot restart a transaction or deduplicate new publications
after retirement. Schema 70 already holds the required terminal states.

## Verification

Kill the listener before discharge and after an independently observed
commit with the reply unread. Verify Released and Accepted respectively,
including queue contents. Exercise explicit rollback, coordinator loss,
deferred commit failure, expired and replaced targets, multiple links,
early settlement, tag reuse and eight 32-byte tags. Generate window and
batch replacement cases, fuzz both wire formats and benchmark discharge
snapshot encoding and replacement in a full batch.
