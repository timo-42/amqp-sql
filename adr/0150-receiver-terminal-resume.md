# ADR 0150 – Resume terminal receiver deliveries

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [receiver suspension](0085-receiver-suspension.md) on the original
session to handle terminal receiver states under
[AMQP transport §2.6.13](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-resuming-deliveries).
Check every entry of a complete map before installing any state. Match
the original four-byte tags in any order. See [ADR 0151](0151-receiver-payload-replay.md) for null states.
Accept Accepted, Rejected, Released and Modified with delivery-failed
and undeliverable-here. Reject Modified annotation patches on Attach,
incomplete or conflicting maps and changes to a pending outcome.
Use ordinary Disposition for annotation updates.

Use one byte per existing delivery slot. Remove terminal tags from
old session disposition ranges. Preserve claim deadlines and require
fresh credit. For a pipelined Flow without delivery-count use the
initial delivery count from this Attach. Repeated grants with an omitted
count cannot replenish spent credit. Service these claims before another queue pull, even
with a full eight-slot window. Apply the same settlement and exclusion
rules as for an ordinary disposition. Do not start a second settlement
for a claim controlled by a transaction. If a deadline expires with a
pending resume, close the link and recover its claims through cleanup.

Only after commit, send a settled Transfer with resume set, the original
delivery tag, a fresh delivery ID and the terminal outcome. Omit the
payload. Consume one link credit and one session transfer. A commit
error cancels the link without advertising settlement. Connection loss
still uses ordinary claim recovery. No new database state is required.

## Verification

Generate serial wraparound, both map widths, reversed tag sets, short
outputs and invalid maps. Run the eight-slot resumption sequence through
the transport fuzzer and instruction benchmark. PostgreSQL wire cases
cover stale dispositions, one credit at a time, conflicting reattachment,
queue contents and a deferred commit error.
