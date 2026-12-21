# ADR 0142 – Resume idle AMQP 1.0 queue and exchange publishers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0143](0143-unsettled-publishers.md) supersedes the restriction on
suspension with outstanding nontransactional publisher outcomes.

Extend [cross-session links](0131-cross-session-links.md) to fixed
publisher targets on the same connection. Follow the [AMQP transport
rules for Attach](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-attach).
Retain the existing link slot and database target ID for up to 30 seconds
after a clean non-closing Detach. Release both handle numbers immediately.
A partial transfer, an outstanding second-mode outcome, a link error or
target expiry on detach takes the closing path.

The default target expires on session End. Echo explicit link-detach and
connection-close policies on fixed targets, including their bytes in the
Attach limit. For connection-close retain an idle publisher across clean
End with the same invalid session marker used by receivers. End cannot
extend an existing suspension deadline. Do not retain publishers across
loss of the connection. Preserve the existing dynamic queue lifetime rules.

Reattach by directional name with the original encoded address, expiry
and settlement modes. Accept omitted unsettled state or a complete empty
map in either width. Return an empty map for explicit recovery. A mismatch
returns a null target and a closing Detach. Accept the new sender's initial
delivery count, negotiate the two handles on the destination session,
and grant fresh credit subject to publisher pressure. A suspended link
tracks pressure changes without referencing a released session or handle.

Keep the original queue or exchange ID. Reattachment cannot create a
missing plain queue or redirect an authorized link to a different target.
The existing permission and target revision checks on publication still
apply. Deleting and recreating the target causes Released and Detach on
the stale publisher. The new object receives no message from that link.

## Verification

Generate counts, handles, expiry policies, settlement modes, pressure,
map widths and conflicting recovery requests. Verify expiry and handle
reuse, including after clean End. PostgreSQL tests publish before and
after a session move, replace both kinds of target, and check closing
behavior for link-detach and outstanding second-mode settlement. Replay
the connection-scoped recovery and publication in the AMQP 1.0 fuzzer
and instruction benchmark.
