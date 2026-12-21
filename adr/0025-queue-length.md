# ADR 0025 – Queue length limits and publisher rejection

- **Status** Proposed
- **Date** 2026-12-20

## Context

The broker's storage ceiling covers properties and bodies of both ready
and leased messages. [RabbitMQ queue length limits](https://www.rabbitmq.com/docs/maxlength)
for classic queues count ready messages and their body bytes. The two
limits serve different purposes.

## Decision

Accept nonnegative integer `x-max-length` and `x-max-length-bytes` arguments
that fit a signed 64-bit counter. Accept `drop-head` (the default) and
`reject-publish` for `x-overflow`. Reject unsupported or duplicate fields.
Encode the arguments in fixed order as three big-endian integers with -1
for omission. Keep empty arguments compatible with schema 9.

Store limits and counters on the dispatch row. Only queues with a byte
argument need a ready-body counter. Cache body length on outstanding
claims to account for negative acknowledgement, cancellation, delivery
expiry and dispatch lease takeover. Existing queues have no arguments
and need no log scan during migration.

Lock all targets by increasing ID before deciding admission. An explicit
reject policy skips full queues and still appends to the others in the
same transaction. Advance the publisher sequence even if every target
rejects the message. Once the transaction commits, report Basic.Nack
when confirms are enabled and Released for unsettled AMQP 1.0 transfers.
A requeue on a reject queue can temporarily exceed its limit. Block new
admissions until they fit again.

For drop-head, trim on the locked dispatch row whenever the ready count
increases. Consume returned entries first and then advance the immutable
log cursor. Leave leased messages untouched. Limit one publish to 256
evictions per queue. On a return or lease recovery, allow up to the
larger of 256 and the configured outstanding delivery limit. Exceeding
the budget or the hard storage ceiling aborts the transaction, including
all other target writes. A confirmed publish receives Basic.Nack on
definite rollback. A non-confirming Basic publisher gets a channel error
on rollback. Existing database deadlines also apply.

Dead-lettering and `reject-publish-dlx` remain pending.

## Verification

The declaration decoder has generated round trips, integer domain tests,
a fuzz seed and an instruction benchmark. PostgreSQL tests cover upgrade
with pending messages, lease recovery, purge, competing publishers and
rollback at the eviction bound. Pika and Proton cover partial fanout,
negative outcomes, retry, requeue, zero limits, metadata overhead,
inequivalent declarations and restart.
