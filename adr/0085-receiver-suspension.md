# ADR 0085 – Suspend and resume AMQP 1.0 queue receivers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0157](0157-received-recovery.md) extends receiver recovery to
partial unsettled deliveries and Received states on Attach.

A clean Detach with closed false or omitted can suspend a queue receiver
on its session. Return a non-closing Detach, free the handle, discard
unused credit and retain the directional name, delivery count, session
delivery IDs and database registration in the existing link slot. The
registration remains subject to ordinary queue deletion and lease checks.
A receiver with a partial transfer, an explicit link-detach expiry policy
or a volatile reply address follows the closing path. Management links
and coordinator links retain their existing teardown rules.

While suspended, continue to accept session dispositions, including
transactional outcomes. Keep the existing delivery and transaction
deadlines. Do not send transfers. Bound suspension to 30 seconds from
Detach, even when other frames arrive on that session. On expiry,
unsubscribe and requeue through the existing channel scope. No frame
can refer to the released handle, which might have been reassigned.

Reattach on the same session by directional link name, even if all link
slots are occupied. Require the same queue address, settlement modes,
filter, priority and message limit. Accept a complete map containing
each outstanding four-byte tag once with null state, in any order.
Omission is equivalent to an empty map. Check at most eight entries
against the fixed slots from [ADR 0084](0084-unsettled-deliveries.md).
Return the broker's map and current delivery count. Require fresh Flow
credit to resume transfers. Reject conflicting state with a closing
Detach and clean up before replying.

[ADR 0150](0150-receiver-terminal-resume.md) extends the map rules to
terminal receiver outcomes and defines when their delivery IDs change.

The retained state is scoped to the session. Recovery after session End,
connection loss or restart, and reconciliation of divergent delivery
states remain open.

## Verification

The transport model covers both map widths, serial rollover, mismatches,
credit reset and absolute deadlines. A fuzz seed and benchmark resume
a full eight-delivery window. PostgreSQL tests check session settlement,
transactional discharge, duplicate tags, expiry and handle reuse.
Broker-J exercises empty-map recovery and discharge after receiver Detach.
