# ADR 0041 – Handshake admission and SASL pacing

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use three independent limits per broker process. They apply equally to
AMQP 0-9-1 and 1.0, including test mode.

| Scope | Default rate | Burst | Behavior at capacity |
|---|---:|---:|---|
| TCP accepts | 1,000/s | 64 | Pause listener interest until the next permit |
| All SASL checks | 125/s | 64 | Retain the completed input frame until eligible |
| SASL checks per canonical IP | 8/s | 8 | Same absolute pre-open deadline |

The **concurrent** pre-open budget is 128 sockets, at most 32 from one
source. Every such socket also consumes an ordinary connection slot.
The smaller budget is enforced with unique permits. Successful Open,
setup failure, disconnection and deadline expiry all return the permit.
Keep the pre-open budget below the configured connection capacity to
reserve headroom. Exhaustion of the global handshake budget clears
readiness. Excess sockets are closed before any database access.

Lower a default budget that was not set explicitly to fit a smaller
connection capacity, and the per-source default to fit the global one.
A lowered budget can equal the capacity and leave no headroom. Reject
explicit values that conflict instead of changing them.

Canonicalize IPv4-mapped addresses and ignore source ports. Hash the
canonical address with a process-local key created at startup. Each
bucket holds four full addresses. Never replace a source that has an
active permit or an unexpired rate charge. A collision with four
protected entries rejects the new socket. This trades occasional
false rejections for a constant work bound and prevents reconnects or
evictions from resetting a source's rate limit. A proxy or NAT can make
many clients share one allowance. The limits are local to each process.

For an interval T and burst B, track the end of the outstanding work
in monotonic nanoseconds. A check at time t is eligible when that end
is at most t + (B − 1) × T. Successful admission advances the end to
max(t, end) + T. For SASL, update both clocks together only when both
allow the check. Deferral retains the frame and disarms socket reads.
The normal deadline scan rearms a writable event to retry without
reading additional input. Neither deferral nor partial input extends
the SASL deadline. Failed credentials keep the existing 250 ms minimum
response delay. Clear partial and deferred credential bytes on teardown.

## Verification and limits

Compare deadlines to explicit token balances in property tests. Exercise
full buckets, retained debt, address normalization, saturation, permit
release, expiry and buffer clearing. The admission fuzz target and
instruction-count benchmark cover the same state transitions.
Local socket tests exercise both protocols, source isolation, continued
channel traffic, backlog recovery and pacing. Production password
verification, user quotas and cluster-wide limits remain separate work.
