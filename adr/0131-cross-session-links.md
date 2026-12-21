# ADR 0131 – Move suspended AMQP 1.0 links between sessions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0157](0157-received-recovery.md) extends receiver recovery to
partial unsettled deliveries and Received states on Attach.

Extend [receiver suspension](0085-receiver-suspension.md) and
[directional name checks](0102-duplicate-link-names.md) across the sessions
of a connection. Follow [AMQP transport §2.6.1](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-link-naming).
Scan the configured link slots once on Attach. A handle collision on the
destination session takes precedence. Refuse a conflicting directional
name with a closing Detach carrying amqp:resource-locked. When no slot is
available to track that Detach, end the requesting session.

An idle suspended receiver or suspended dynamic publisher may move to
another live session of the same connection. Keep its slot, queue identity,
subscription, delivery count and dynamic lifetime. Check the original
source settings and resume map. Send Attach and subsequent traffic on the
new local channel. Require fresh receiver credit. End of the old session
cannot reclaim the moved link.

Outstanding delivery IDs belong to their session. Refuse a move while
any are unsettled, preserving the original session's right to settle or
resume the link. A receiver cannot suspend mid-transfer. A dynamic
publisher cannot suspend with an incomplete transfer or an outstanding
settlement window.

## Session End

Echo a requested connection-close expiry policy on eligible queue
sources, including filtered and dynamic sources. Include the encoded
symbol in the frame budget. On clean peer End retain an idle source with
this policy, even without a prior Detach. Invalidate the handle and
session association. The internal channel marker u16::MAX cannot name
a local slot because the configured number of sessions fits a u16.
Return session quota through the existing committed lease update.
An unrelated session may immediately reuse the slot.

Keep the original 30-second suspension limit. A clean End starts that
timer for a newly suspended link and cannot extend one already running.
Closing Detach, End with an error, a partial or outstanding delivery at
End, and ordinary session expiry retain the existing cleanup behavior.
Expired registrations release through the existing database cleanup path.
The transport does not retain link state across connection loss or restart.

## Verification

Generate local and remote channel combinations, settlement modes, explicit
nulls, session errors and dynamic lifetime policies. Check the destination
channel, deadline, credit reset and slot reuse. The PostgreSQL wire tests
check the registration token and channel quota across End, conflicting
names, settlement on both sessions, ownership of a dynamic queue and
requeue on session loss. Exercise both paths in the AMQP 1.0 transport
fuzzer and instruction benchmarks.
