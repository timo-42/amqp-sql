# ADR 0021 – AMQP 1.0 queue consumers

- **Status** Proposed
- **Date** 2026-12-20

## Context

An AMQP 1.0 queue source must participate in the same exclusive access,
auto-delete and dispatch rules as AMQP 0-9-1 consumers. Multiple links
can share a session. Delivery IDs are scoped to that session, while a
PostgreSQL receiver lease belongs to one consumer.

## Decision

Use the [subscription registry](0016-queue-lifecycle.md), push scheduler
and shared message pool. Each connection speaks one protocol, so link
slot i uses the state and database scope of channel i + 1. The startup
limit for link slots is 65535. Register a subscription before returning
Attach. An idle link still probes its registration for renewal and queue
deletion. Check both peer link credit and the peer session window before
requesting a manual claim.

Start with unsettled transfers and receiver settle mode first. Only a
committed claim can generate Transfer.
Write at most one frame per scheduler turn, up to the peer's frame limit.
The first frame uses a session delivery ID and consumes one link credit.
Each frame consumes one session window slot. The next Flow accounts for
frames already sent since the peer's next-incoming-id. On an empty queue,
drain unused credit by advancing the delivery count and returning Flow.

Use [RabbitMQ property conversions](https://www.rabbitmq.com/docs/conversions)
for common Basic properties. Encode a binary Data body. Reconstruct the
bounded metadata prefix when framing, allowing cuts inside properties as
well as the body. Map a redelivered flag to delivery-count one. If the
message cannot be represented, detach and requeue it with the original
properties intact.

A disposition range visits matching pending deliveries in bounded link
slot order. Each settlement is a separate transaction. Send a requested
sender disposition only after all matching transactions commit. Accepted
and Rejected remove the claim. Released and simple Modified requeue it.
Delay closing Detach, End and Close replies until affected subscriptions have been
removed and outstanding claims requeued. The 45-second delivery deadline
initiates link cancellation. Connection loss uses the existing best-effort
cleanup and lease expiry path.

[ADR 0084](0084-unsettled-deliveries.md) extends settlement to multiple
independent claims per link.

## Verification

The transport model checks the peer frame budget, serial numbers, credit,
drain, window exhaustion, resumption and property parsing. The AMQP 1.0
fuzz corpus and instruction benchmarks cover both directions. PostgreSQL
tests exercise Proton and Pika, two links in a disposition range, deferred
settlement failure, shared sessions, large messages, unsupported metadata,
redelivery and cleanup.
