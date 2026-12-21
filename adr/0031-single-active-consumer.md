# ADR 0031 – Single active consumer

- **Status** Proposed
- **Date** 2026-12-20

## Context

Some consumers need a standby that can take over without competing for
messages while the active consumer waits for credit. The
[RabbitMQ single active consumer extension](https://www.rabbitmq.com/docs/consumers#single-active-consumer)
allows this on a per-queue basis.

## Decision

Accept a boolean `x-single-active-consumer` in Queue.Declare. False and
omission are equivalent. True appends one byte to the canonical queue
arguments, whose previous encodings were multiples of eight bytes.
Schema 15 adds a flag to the queue row, defaulting to false for existing
queues. Passive declarations leave it unchanged. An exclusive consumer
on a single active queue is rejected with 403, even on an empty queue.

Assign a fixed turn from the ADR 0030 sequence at registration under the
queue lock. Under the dispatch lock, select the oldest live registration
by that turn across all owners, then check readiness. A consumer waiting
for credit keeps its turn. The same selection applies to AMQP 0-9-1
consumers and AMQP 1.0 receivers. Higher priorities cannot preempt the
active consumer. Basic.Get remains an independent pull operation.

## Consequences

The next eligible probe after committed cancellation, disconnect cleanup
or lease expiry selects the oldest survivor. No separate promotion update
is needed. Unsettled deliveries can pin dispatch to the previous owner
until settlement or lease expiry under ADR 0010. A lost connection can
therefore delay takeover. We use deterministic registration order and
do not currently send AMQP 1.0 activity notifications.

## Verification

Generated declarations combine all six arguments in both orders. Tests
cover duplicate keys, every boolean byte, conflicting redeclarations,
restart, exclusive consumers, rollback, expired owners, credit exhaustion
and handoff across brokers and protocols.
