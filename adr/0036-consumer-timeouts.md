# ADR 0036 – Consumer acknowledgment deadlines

- **Status** Proposed
- **Date** 2026-12-20

## Context

A channel can hold deliveries from queues with different timeouts. Its
first delivery tag need not have the earliest deadline. A long consumer
timeout must also allow another broker to recover after an instance dies.

## Decision

Keep the existing 45-second default. Accept a positive 32-bit millisecond
value through `Limits.consumer_timeout_ms` or `--consumer-timeout-ms`.
The queue argument `x-consumer-timeout` overrides that value. Check the
argument on active redeclaration and persist only explicit overrides.

The broker samples monotonic time before requesting a delivery. Schema
20 stores the resulting absolute deadline and tag on manual claims. The
database compares monotonic values only within the same receiver, whose
identifier never spans process restarts. Queue deletion preserves both
values on retired tags. Each settlement returns the earliest remaining
deadline across live and retired rows, with ties broken by tag.

Run timeout actions from the existing 100 ms timer checks. Use the
original consumer handle and generation from the credit window to avoid
canceling a replacement subscription. With cancellation notifications,
unsubscribe and return the expired push delivery in one transaction.
Other outstanding tags remain individually settleable. For Basic.Get or
peers without cancellation support, return the channel's deliveries and
close the channel with 406. Release a complete AMQP 1.0 delivery with a
settled sender disposition. Detach if a partial transfer stalls. Apply the
failure accounting in ADR 0034. Send cancellation, channel timeout or
release notifications only after the corresponding transaction commits.

Keep the dispatch lease at 60 seconds. Give each manual claim a database
recovery time of at least 60 seconds and at least 15 seconds beyond its
consumer timeout. An independent maintenance transaction renews up to 64
live dispatch leases for long claims when 30 seconds or less remain.
Check ownership and expiry under the dispatch lock. Skip busy rows and
never renew an expired lease. Losing the broker still permits takeover
after the last dispatch lease expires.

## Verification

The SQL tests use synthetic monotonic samples, reverse the delivery and
deadline order, retire a queue, roll back settlements and renewals, and
exercise lease takeover. Live tests verify consumer isolation, Basic.Get
channel closure, configuration bounds, lease renewal, and AMQP 1.0 release
and redelivery on the same link. Generated tests check credit ownership,
declaration decoding and disposition encoding.
