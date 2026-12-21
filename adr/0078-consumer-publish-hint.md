# ADR 0078 – Wake idle consumers on a local commit

- **Status** Proposed
- **Date** 2026-12-20

## Decision

After an accepted, unstaged Basic publish through the default exchange,
remember the routing key and monotonic completion time in one slot per
listener. Each listener serves one vhost. Replace the previous hint
without scanning subscriptions. Keep the existing bounded rotation.

An empty Basic claim may retry early when a later commit names the same
queue. A fresh empty result consumes that opportunity. Successful claims
resume normal polling. Credit probes, paused windows and AMQP 1.0 link
delays cannot be shortened by hints. All priority, queue identity and
delivery decisions still run in PostgreSQL. Lost hints, other exchanges,
transactions and remote commits retain the 100 ms fallback.

## Verification

Model matching, stale and overwritten deadlines, credit probes and
saturating time. Exercise retries in the consumer fuzz target and
benchmark and run the Java priority and QoS tests.
