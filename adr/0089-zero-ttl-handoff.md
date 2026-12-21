# ADR 0089 – Deliver zero-TTL messages to a waiting consumer

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend [message expiry](0026-message-expiry.md) to follow
[RabbitMQ zero-TTL delivery](https://www.rabbitmq.com/docs/ttl).
A fresh append with zero queue or message TTL can go to a consumer
that is ready when the message arrives. An absolute expiry already in
the past prevents delivery. Retain the immutable expiry on the log row.

Schema 47 stores at most one offer per queue on its locked dispatch row.
Only offer an arrival when the ready set was empty, the append survived
overflow trimming and delivery capacity is available. Apply dispatch
ownership, single-active ordering, consumer priority, turn and subject
eligibility. Reserve the exact sequence for the selected broker and
consumer generation. A later registration, a competing subscriber or
Basic.Get cannot claim it. If no consumer qualifies, normal expiry and
dead-letter handling apply.

Allow up to 250 ms for the selected consumer's next dispatch poll, capped
by any absolute expiry. This covers two ordinary 100 ms poll intervals.
Cache the deadline on dispatch for the existing expiry sweep. A failed
claim rolls back the reservation changes. Losing readiness invalidates
the offer. Cancellation cannot transfer it to a new generation. A claim
reports zero remaining lifetime and consumes the offer. Requeue therefore
uses the original, already expired deadline. A backlog or an existing
offer prevents another immediate handoff on the same queue.

Register AMQP 1.0 receivers without initial credit. Basic consumers
start with the channel's current eligibility. A successful claim that
uses the last available credit withdraws readiness in that transaction.
A probe that finds no message spends no credit.

Extend [local publish wakeups](0078-consumer-publish-hint.md) to named
exchanges. A committed routing key can wake an idle Basic consumer on
a same-named queue. A key need not match a destination. False positives
cost a normal eligibility check, and missed hints retain the poll fallback.

## Verification

Run the Java queue, message and combined TTL suites with restart
coverage. Exercise credit exhaustion, rollback, generation changes,
filtered priority and quorum queues, single-active delivery, fanout,
dead-lettering and a remote receiver across two broker instances.
Model the final credit in both protocols and include it in fuzz and
instruction-count checks.
