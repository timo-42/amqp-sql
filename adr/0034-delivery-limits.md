# ADR 0034 – Poison message delivery limits

- **Status** Proposed
- **Date** 2026-12-20

## Context

A repeatedly failing delivery can prevent progress for a queue. Returning
a message voluntarily need not indicate a consumer failure. Use the
distinction in [RabbitMQ poison message handling](https://www.rabbitmq.com/docs/quorum-queues#poison-message-handling)
for the broker's existing queues.

## Decision

Accept `x-delivery-limit` as an integer from -1 through 2147483647 at
Queue.Declare. A nonnegative number is the maximum number of failed
returns before the next failure removes the message. Zero permits only
the original attempt and voluntary returns. Explicit -1 enables tracking
without a limit. Omission retains unlimited retries and the original
Basic headers. Active redeclaration checks the value. Store an explicit
limit in a four-byte suffix to the existing argument encoding.

Schema 18 records prior returns and failures on the bounded outstanding
delivery row. Each counter saturates at the largest AMQP uint. Returning
a lease on channel or connection cleanup, lease takeover, individual
expiry, Basic.Reject with requeue or Modified with delivery-failed set
counts as a failure. Basic.Nack with requeue, Basic.Recover, Released
and Modified without delivery-failed are voluntary returns. Rejection
without requeue and acceptance settle the delivery immediately.

Under the dispatch lock, remove exhausted deliveries and charge back
their stored bytes in the settlement or recovery transaction. Only
remaining returns contribute to the ready counters. Keep the immutable
message log and partition pin rules in ADR 0010. On rollback the lease,
counters and body remain available for recovery.

AMQP 1.0 header delivery-count reports prior returns, including releases.
Encode a full uint above 255. Basic deliveries on configured queues
replace any publisher-supplied `x-delivery-count` and `x-acquired-count`
with failed and total prior returns respectively. Write the two long-long
fields directly to the outbound header. Reserve 56 bytes of negotiated
frame capacity before committing the claim. This upper bound covers two
26-byte fields and a new four-byte table length.

## Consequences

The database cannot reconstruct exact historical counts on upgrade.
A legacy returned row starts with one prior return and no known failures.
A near-limit Basic header can require a larger negotiated frame.
Messages exceeding the failure limit are discarded. Dead-letter routing
remains pending. No implicit delivery limit is applied to existing queues.

## Verification

PostgreSQL tests exercise rollback, saturation, mixed lease recovery,
expiry, frame capacity and reclamation. Pika, Proton and raw frame tests
cover restart, prefetch, channel cleanup, release, modification, repeated
nack, rejection and publisher-supplied counters. Generated tests check
argument domains, Basic field preservation, frame bounds, Modified flags
and compact and full uint delivery counts.
