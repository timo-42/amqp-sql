# ADR 0066 – Subject filters on priority and quorum queues

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Schema 42 extends [exact](0064-exact-subject-filters.md) and
[topic](0065-topic-subject-filters.md) selection to classic priority and
quorum queues. Use the same ordered window for consumer eligibility and
the final claim under the dispatch lock. Project subject metadata only
until a match is chosen.

For classic queues, search the current priority cycle before considering
new arrivals. A filtered receiver can take a newer matching message
while an older unmatched message keeps its place in the current cycle.
For quorum queues, search genuine returns in return order, then fresh
messages by descending priority. Within a priority level merge skipped
and unread messages by sequence.

Advance only the chosen level. Preserve earlier unread messages at that
level as unseen outstanding rows. A skipped message remains ready and
its first delivery has zero prior deliveries. Include it when computing
the head for expiry and eviction. Only an actual requeue receives a
quorum return order. Commit the claim, cursor and skipped rows together.

## Limits and verification

Inspect up to 256 ready entries, with up to two passes over the configured
priority levels. Across levels, a succession of claims could otherwise
accumulate skips beyond one window. Refuse a claim that would exceed
255 unseen rows per queue before changing its cursors. As with a search
that exhausts the window, detach the affected link with
`amqp:resource-limit-exceeded`. Other consumers can drain the backlog.

The PostgreSQL storage suite compares both orders to randomized models
with settlements and rollbacks. It also checks expiry, upgrade, eviction
and the aggregate skip limit. The queue suite checks restart across
protocols. The subject matcher suite measures a full 256-level window.
