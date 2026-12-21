# ADR 0030 – Consumer priorities

- **Status** Proposed
- **Date** 2026-12-20

## Context

[RabbitMQ consumer priorities](https://www.rabbitmq.com/docs/consumer-priority)
prefer active higher-priority consumers and rotate among equals. Queue
registrations span broker processes. A consumer waiting for prefetch
credit must keep its registration without preventing delivery to others.

## Decision

Accept one integer `x-priority` argument on Basic.Consume within the
signed 64-bit storage range. Advertise `consumer_priorities` in
connection.start. This adds 22 bytes to the handshake budget in ADR 0015
B4 with the same eight writes. On an AMQP 1.0 receiver, read the
[`rabbitmq:priority` Attach property](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_amqp_session.erl)
as a signed AMQP int. Reject duplicate or mistyped priority properties.
Both protocols default to zero.

Schema 14 stores priority, readiness and round-robin order with each
registration. A sole consumer needs only its ordinary 60-second lease.
Adding competition limits readiness to two seconds. Active probes
refresh it when one second or less remains. Probes without credit
clear readiness. A consumer that loses network progress stops winning
contested claims after its last readiness deadline. Returning Basic
credit wakes the corresponding live consumer generation. When a Basic
settlement releases the last outstanding tag on a channel, the same
transaction restores readiness for all its live subscriptions. This
prevents probe order from deciding which priority wins after a bulk
acknowledgment. Partial settlements still use per-consumer probes.
AMQP 1.0 dispositions do not replenish link credit.

Choose the highest ready priority under the queue dispatch lock. Break
ties by the oldest turn, then broker and consumer identity. A successful
claim with equal-priority peers moves the winner to the back in the
same transaction. A rollback can skip a sequence number without
changing the order. The noncycling bigint sequence lasts over 292 years
at one billion turns per second. Basic.Get bypasses consumer selection.

## Consequences

The dispatch lease in ADR 0010 P5 takes precedence. While unsettled
deliveries pin the dispatcher, only that broker's consumers can compete.
When the lease is released or expires, the next selection considers all
live owners. Availability changes propagate through the existing polling
loop. A blocked or stalled peer can briefly delay another subscriber.

## Verification

Generated tests cover signed and unsigned Basic integers, compact and
full AMQP ints, nested Attach properties and consumer generation reuse.
Storage tests exercise lease ownership, expired readiness, rollback and
resumption. Pika and Proton tests cover competing brokers, cross-protocol
credit, global and individual prefetch, cancellation, invalid priorities
and round-robin order.
