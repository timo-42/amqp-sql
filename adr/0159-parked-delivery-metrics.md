# ADR 0159 – Observe durable sources and parked work deliveries

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[Parked work deliveries](0158-durable-work-queues.md) hold storage when
a durable receiver disconnects. Neither ready nor leased counts include
these deliveries. Extend the [cached storage observation](0040-observability-and-drain.md)
with three gauges from the same statement snapshot.

- `amqp_sql_durable_sources` counts all saved receiver configurations in
  the listener's virtual host, including streams and attached receivers.
- `amqp_sql_messages_parked` counts outstanding work deliveries in epoch
  zero with a saved source identity and a live delivery ID.
- `amqp_sql_messages_parked_bytes` sums their body lengths. Properties,
  partition overhead and unrelated messages in pinned segments are
  excluded. A zero-byte delivery still contributes to the count.

Use the source primary key and work window index from schema 75. Read at
most the configured consumer limit plus one source. Limit each lookup to
eight claims plus one row to detect an inconsistent window. Read only
claim metadata. A ninth parked row invalidates the sample. If a separate
broker admitted more sources than this listener's budget, omit the three
gauges together and publish the independent queue totals. Never publish
an incomplete sum. A later complete sample restores the gauges.

Keep the five-second sampling interval, query deadline, readiness rules
and fixed HTTP response buffer. The scrape path performs no SQL and
exposes no entity identifiers. Use a constant table of decimal pairs to
render counters within the existing instruction budget.

## Verification

Exercise disconnect, recovery, settlement and closing Detach with two
virtual hosts. Check zero-length bodies, properties, out-of-order
settlement, omission at 4,097 sources and recovery at 4,096. Validate the
exposition with promtool. Generate invalid database rows and snapshots
with optional gauges. Check maximum-width counters, exact Content-Length,
HEAD and short output. Fuzz and benchmark both the row and HTTP codecs.
