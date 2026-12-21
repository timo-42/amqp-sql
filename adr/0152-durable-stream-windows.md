# ADR 0152 – Durable AMQP 1.0 stream delivery windows

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0158](0158-durable-work-queues.md) adds level 2 recovery across
connections and restarts for work queues.

[ADR 0157](0157-received-recovery.md) extends receiver recovery to
partial unsettled deliveries and Received states on Attach.

Extend [durable receiver configurations](0132-durable-receivers.md)
with Source durability `unsettled-state` (2) for streams. Require expiry
`never`, timeout zero and an unsettled or mixed sender mode. Preserve
the account, virtual host, container, directional link name, queue identity,
settings, permissions and lease checks from level 1. A distinct settings
version prevents switching levels on an existing lease. A closing Detach
deletes the configuration and outstanding offsets.

Stop older listeners before migration. Schema 71 adds a bounded array
of at most eight offsets per durable source. The level 2 checkpoint
identifies the next unread position. In the pull transaction append
the selected offset to the array and advance the checkpoint. In the
settlement transaction remove only the corresponding offset. A gap
therefore cannot cause a later settled record to be replayed. Keep
the level 1 oldest-hole rule unchanged. Neither level pins log segments.

Reacquire an expired or disconnected registration under the existing
locks. Discard offsets below the retention floor. Rebuild live claims
with a new receiver, fresh database tags, new acknowledgment deadlines
and the new subscription token. Reserve their share of unacknowledged
capacity before sending Attach. Decline the link and clean up its lease
if capacity ran out. Cleanup removes the subscription before retiring
claims. Limit settlement updates to the current live registration so
late cleanup from another instance cannot settle a new claim.

Use each nonnegative stream offset encoded in eight big-endian bytes as
a delivery tag. Return the committed window on Attach. Ignore peer-only
entries. Apply [terminal outcomes](0150-receiver-terminal-resume.md)
before replaying null states under [the replay rules](0151-receiver-payload-replay.md).
A stored offset missing from the peer's complete map can represent a
crash after claim commit but before the first Transfer. Send its data
with resume false. Use fresh session delivery IDs on every attachment.
Check the maximum Attach size including a full window. Every transfer
requires fresh session and link credit.

## Verification

Test a restart across an out-of-order settlement gap, unobserved transfers
after process death, competing owners, stale cleanup, deferred settlement
failure and retention. Suspend and resume on one session, drop the socket,
reject duplicate tags and verify the original delivery is still recoverable.
Exercise schema upgrade and repeated migration,
rollback and re-registration against an offset model. Generate valid
and malformed offset rows and maps, fuzz restoration and transfer, and
measure an eight-record recovery with Callgrind.
