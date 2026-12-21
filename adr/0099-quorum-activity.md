# ADR 0099 – AMQP 1.0 quorum consumer activity

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement the [RabbitMQ link state property](https://www.rabbitmq.com/docs/amqp)
for [quorum queues](0050-quorum-queues.md). After the first usable grant
of link credit, include a symbol key `rabbitmq:active` and a boolean value
in the properties map of a link Flow. Report true for competing consumers.
For a [single-active queue](0031-single-active-consumer.md), report whether
the receiver holds the oldest live registration across both protocols.
Keep registration order and the existing rule against priority preemption.

Use the existing subscription probe, including while credit is withdrawn.
Read the queue type and oldest live turn only for the initial report and
for waiting consumers. Apply the result after the database operation
completes. A committed delivery proves promotion even when cancellation
happened after the probe snapshot. Emit the notification before starting
a transfer. Flow carries current session and link counters and spends no
credit. Suppress duplicate reports. An active registration cannot lose its
turn while live, so stop polling for changes once promoted. Clear the
report state on suspension and wait for new credit on resume.

Classic queues and volatile direct replies get no activity notifications.
No schema change or separate polling timer is needed.

## Verification

Model first reports, repeated probes, promotion, credit preservation and
short buffers. Exercise the sender through the transport fuzz target and
benchmark the standby to active transition. PostgreSQL tests check initial
credit, queued deliveries, and a cross-broker handoff with credit withdrawn.
Also check that expiry of an AMQP 0-9-1 registration promotes the standby only after commit.
