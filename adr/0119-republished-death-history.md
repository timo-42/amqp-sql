# ADR 0119 – Republished Basic death history

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [ADR 0035](0035-dead-letter-exchanges.md) for AMQP 0-9-1 clients
that republish a message with an existing `x-death` array. The pinned Java
client exercises both counted tables in arbitrary field order and older
tables with one entry per event. Treat this history as advisory application
metadata. It can include client-supplied counts. Applications must not
use those counts to enforce authorization or broker delivery limits.

Derive the current event, first and last death headers, routing key and
destination from broker state. Only the PostgreSQL death path controls
cycle detection. Keep the existing fast path for records forwarded by the
database. No schema change or trust flag comes from the client.

Read at most 64 tables with at most 16 fields each. Require queue, reason,
exchange and a routing key array. Bound keys to the same 17 visible keys
as an ordinary death. Validate string widths, supported reasons, positive
integer counts, decimal expiration and timestamp conversion to milliseconds.
Ignore unknown fields. Discard the supplied history on duplicate recognized
fields, invalid values or excess input. The broker still records the
current event.

Emit at most 16 entries in recency order, with the current event first.
Merge repetitions by queue and reason with saturating signed 64-bit counts.
A missing count means one event. Leave missing timestamps absent until
an actual event for that pair can supply them. Use the existing Basic
and AMQP 1.0 encoders for subsequent deliveries.

## Verification

Compare generated inputs to a bounded list model including repeated pairs,
saturation and excess history. Check a previously untimed entry on its
next real occurrence, malformed metadata, first and last headers, routing
isolation and Proton delivery. Exercise the publish fuzz target and
instruction benchmarks on single and maximum legacy arrays. Run the
Java client's DeadLetterExchange and XDeathHeaderGrowth tests unchanged.
