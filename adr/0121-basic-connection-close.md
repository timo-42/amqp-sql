# ADR 0121 – Wait for Basic channel cleanup on connection close

- **Status** Proposed
- **Date** 2026-12-20

## Decision

When a 0-9-1 client sends `connection.close`, defer `connection.close-ok`
until PostgreSQL commits the release of the connection's resources and
requeues unsettled deliveries on every channel. Otherwise an immediate
reconnect can see an empty queue while the previous connection still
owns the delivery.

Reuse the connection cleanup statement. It releases connection resources,
removes subscriptions and settles at most one channel's receiver per
transaction. The release operations are idempotent. Walk the configured
channel slots in order with a fixed cursor and one request in flight.
When only subscriptions, exclusive queues or a connection lease need
cleanup, submit a single request without a receiver. Keep the existing
close deadline and database timeouts.

If a later transaction fails, earlier requeues remain committed.
Drop the transport without acknowledging the close. As on abrupt socket
loss, try cleanup immediately and rely on lease recovery for remaining
work. Preserve local delivery credits until teardown.

## Verification

Use two channels with independent deliveries. Lock the second outstanding
row and verify no reply arrives until release. Check both deliveries are
available for immediate redelivery. Abort the second requeue at commit and
verify the first channel's message is available, the second is still leased
and no close reply was sent.
