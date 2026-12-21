# ADR 0073 – Global prefetch gates automatic deliveries

- **Status** Proposed
- **Date** 2026-12-20

A full AMQP 0-9-1 global prefetch window pauses every push consumer
on that channel. An automatic delivery requires an open window but
does not consume a credit. Individual prefetch still applies only to
manual acknowledgements. Channel flow, subscription renewal and the
committed settlement rules of [ADR 0030](0030-consumer-priorities.md)
remain in effect. Basic.Get continues to bypass push credit.

The generation model mixes manual and automatic consumers. Exercise
window changes in the consumer fuzz target and benchmark a full channel.
PostgreSQL tests hold one manual delivery while two automatic messages
wait, then verify both arrive after acknowledgement.
