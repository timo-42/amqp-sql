# ADR 0140 – Fragmented AMQP 1.0 management responses

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Update [ADR 0051](0051-amqp10-management.md) and
[ADR 0052](0052-amqp10-topology.md) to support replies spanning multiple
Transfers. Keep the 3800-byte encoded message limit. The peer's maximum
message size and the configured message slot width can lower that limit.
Preflight the successful response before mutation and retain status 413
for an oversized result. Wait for commit before sending any success bytes.

Apply the peer's Open frame limit to each Transfer. Use the same sender
offset, delivery ID and session window accounting as queue deliveries.
A pre-settled reply consumes one link credit on the first frame and one
session window slot per frame. With the minimum frame size of 512, the
first frame carries 479 bytes and each continuation carries 488. At most
eight frames carry the full response. Increase the fixed connection
output buffer from 4096 to 4224 bytes for the 4001-byte worst-case batch,
the request credit update and a preceding Flow or Detach.

Hold the encoded response in the original request slot. Withhold request
credit until the last fragment. Preserve the existing absolute deadline
across window updates. Detaching either side during a partial reply
invalidates its partner so the next pair cannot inherit a continuation.

A single session window update can unblock multiple pairs. After each
write, continue from the next link slot, emitting at most one more reply
per writable turn under the original write deadline. Stop at the end of
the configured link table. Revisit blocked pairs on a subsequent update.

## Verification

Generate response lengths, frame limits, windows and delivery IDs. Check
the exact payload across fragment boundaries, serial wrap, one delivery ID,
session consumption, credit return and reservation release. Use the same
paired declaration in the transport fuzz corpus and instruction benchmark.
PostgreSQL wire tests cover a stalled response, a shared window, detaching
mid-reply, handle reuse, a constrained message size and commit failure.
