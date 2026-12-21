# ADR 0154 – Recover interrupted stream acquisitions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [transactional stream acquisition](0153-stream-acquisition.md)
and [durable stream windows](0152-durable-stream-windows.md). A local
transaction ends on connection loss. A peer can still have outstanding
delivery tags and even terminal outcomes for provisional transfers. Do
not apply those outcomes on a replacement registration if the transaction
never committed.

Stop old listeners and install schema 73. Existing windows keep their
offsets. Schema 72 stored no transaction boundary, so drain active
transactions before upgrading. For each level 2 source save the first
provisional offset in the same transaction that records its acquisition.
One transaction per connection and the link's credit rules make the
provisional records a suffix of the window. Replay of a preexisting
claim never creates another acquisition. A stream offset filter only
selects the initial position. Transactional credit is valid both on a
filtered stream and after earlier ordinary deliveries.

Keep the delivery query at sixteen parameters. Its fourteenth parameter
distinguishes ordinary delivery, predicate filtering and durable stream
acquisition. Apply the marker only on a successful pull. A missing
matching window aborts that pull.

Append a command for each affected receiver to the bounded discharge
batch, including receivers without any staged outcomes. Clear the
marker only under the live registration and expected first offset.
Settlement and marker removal commit together. If the batch has
insufficient space, discard it and use the ordinary rollback batch.
Live rollback clears the marker on reaching the first provisional
offset. No extra command or memory reservation is needed on abort.

On takeover, after validation of account, source configuration, queue,
lease and permissions, reset both positions to the first provisional
offset clamped to retention. Keep only retained, earlier outstanding
claims. Clear the marker before rebuilding claims. The receiver's map
can resolve these earlier claims. The interrupted acquisitions are
fresh deliveries requiring new credit. A committed acquisition with
no outcome instead follows ordinary unsettled recovery. Failed takeover
rolls back both registration and checkpoint changes.

## Verification

Kill the process before and after discharge with a prior unsettled
record, a transactional outcome and a second acquisition without an
outcome. Check resume flags and exact payloads after takeover. Exercise
failed rewind, deferred commit failure and batch exhaustion. Fail the
second of two receivers and verify both positions roll back. Generate
offset filters and transaction flows, fuzz them and measure acquisition
with Callgrind. Compare migration, randomized provisional boundaries,
rollback order, stale commits and retention against an offset model.
