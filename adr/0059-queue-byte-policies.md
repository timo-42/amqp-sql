# ADR 0059 – Queue body byte policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Schema 38 adds `max-length-bytes` to queue and operator policies.
Take the smallest limit supplied by the winning policies and the client,
including zero. Keep the original argument bytes for redeclaration
and management inspection. As in [ADR 0025](0025-queue-length.md), only
ready message bodies count. The independent storage ceiling includes
properties and leased messages.

Track ready body bytes for every new queue. The existing dispatch
arithmetic already adjusts this field for appends, claims, expiry,
returns and eviction. Reset it on purge or whenever the queue drains.
Retain it after removing the last limit. On older FIFO claims a zero
cached body length can be a placeholder from before schema 10. Resolve
such lengths from the original message before returning the claim.

### Upgrade

Avoid a log scan at migration. A pre-existing queue with an unknown
counter starts tracking when it drains or first needs a byte limit.
For a nonempty queue compute the counter under the dispatch lock before
enforcing the policy. Count returns from the outstanding table joined
to the original messages, excluding active leases. Count unread FIFO
messages after the cursor, or scan the indexed unread suffix at each
priority level, including entries waiting for the next cycle. Check
the number of ready rows and the total against the dispatch state.
Abort the transaction on inconsistency.

Limit this one-time initialization to 65,536 ready messages per legacy
queue, the size of one log segment. A larger queue without a counter
must drain to that threshold or lower before a byte policy can be applied.
The limit only gates initialization. Existing counters support larger
backlogs. The statement deadline and eviction budget from
[ADR 0056](0056-queue-policies.md) also apply. No partial rule change
or partial trim survives failure.

## Verification

The storage suite compares counters with a randomized FIFO model
and checks priority recounts against the quorum model. It covers the
initialization bound across partitions, old lease metadata, requeue,
purge, rollback and multiple targets. Wire tests cover precedence,
empty bodies, negative confirms, restart and cross-protocol delivery.
