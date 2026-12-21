# ADR 0173 – Contain AMQP 1.0 disposition errors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

A Disposition identifies deliveries by session and role. A single range
can include deliveries on several links. End the offending session when
the range is ambiguous or the receiver violates its settlement mode.
Keep other sessions on the same connection usable.

For either role, report `amqp:invalid-field` when the unsigned distance
from first to last is at least half the delivery number space. Preserve
valid ranges across rollover. Check this before looking up outstanding
deliveries or restoring publisher credit. Preserve the existing
[errant link](0138-errant-links.md) rule for valid ranges.

Report `amqp:illegal-state` for a settled Received or an attempt to settle
a live delivery prematurely in [receiver mode second](0024-amqp10-settlement.md).
Check every affected link before starting settlement. A valid unsettled
Received still reports progress. Malformed field encodings remain subject
to the [transport error rules](0079-amqp10-transport-errors.md).

Reuse [session cleanup and the End deadline](0080-session-flow-errors.md).
Discard partial buffers, clean up claims and release session quota before
writing End. Ignore further pipelined dispositions until the peer End.

## Verification

Generate invalid serial ranges in both directions and settled progress
with numeric and symbolic descriptors. Check payload release, deadline,
peer End and surviving session. Exercise invalid ranges in transport
fuzzing and benchmarks. Use PostgreSQL to check a range across two links
with different settlement modes, both claims returned, a pipelined
accept ignored, quota restored and the session slot reused.
