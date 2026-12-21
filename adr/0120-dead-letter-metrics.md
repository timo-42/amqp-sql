# ADR 0120 – Pending dead-letter metrics

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Add two gauges to the storage sample in [ADR 0040](0040-observability-and-drain.md).
The listener reports totals for its active virtual host. Include entries
currently leased to a worker because a lease does not complete forwarding.
Use the same database snapshot for both values.

- `amqp_sql_dead_letters_pending` sums each queue's pending counter.
- `amqp_sql_dead_letter_oldest_age_seconds` measures whole seconds since
  the oldest pending death, independent of subsequent retry times.
  Use PostgreSQL statement time, round down and clamp negative ages to
  zero. An empty backlog also reports zero.

Schema 64 replaces the source index with one on queue ID and death time.
The leading column still supports cascading deletes. The sampler limits
the dispatch rows to the configured queue limit plus one, and retrieves
at most one timestamp per nonempty source. It reads no message bodies.
The HTTP worker reads the cached sample with no extra query, allocation
or label. The readiness decision is unchanged.

## Verification

Upgrade twice with a pending record. Verify deadlines, counts and index
columns. Exercise two hosts with different oldest ages and counts, then
forward one backlog and delete the other source. Check empty values,
isolation, and the absence of private names in scrapes. Test the fixed
response size with maximum counters and generated snapshots.
