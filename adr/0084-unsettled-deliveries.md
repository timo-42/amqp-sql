# ADR 0084 – Multiple unsettled AMQP 1.0 deliveries per link

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Reserve eight delivery slots in each configured link at startup. This
allows pipelining while bounding memory and the work of matching a
Disposition. The global unacknowledged delivery limit, peer credit and
session window still apply. Keep at most one fragmented transfer in
progress per link. On the last frame record the session delivery ID and
its database claim in corresponding slots. Pre-settled transfers leave
no claim behind.

A receiver may report progress with Received during fragmentation or
while awaiting settlement. Validate the section number and offset.
Progress leaves credit, claims and deadlines unchanged. Durable link
recovery remains outside the scope of this decision.

Visit only occupied slots in an inclusive serial range, including ranges
that wrap through zero. Reject ambiguous ranges spanning half the ID
space or more. Never iterate over missing IDs. Reuse slots independently
after settlement. Send one requested sender disposition when the last
matching ordinary claim commits. Enlist transactional dispositions per
claim so other deliveries on that link can still settle independently.
Check the entire range before applying a disposition. A second outcome
for an enlisted delivery closes its link with `amqp:illegal-state` before
any earlier claim in that range can commit.
On abort, requeue receiver-settled claims and retain unsettled claims.

Arm the earliest deadline among the partial transfer and all outstanding
claims. Release expired completed deliveries individually after requeue.
Cancel the link if a partial transfer expires. Closing Detach and session cleanup
cover all remaining claims through the existing receiver scope.

[ADR 0085](0085-receiver-suspension.md) covers non-closing Detach.

## Verification

The transport model checks ranges across rollover, slot reuse and
duplicate dispositions. The fuzz corpus and benchmark exercise a full
window and range settlement. PostgreSQL tests cover out-of-order ranges,
refill, timeout, detach, commit and rollback alongside ordinary settlement.
