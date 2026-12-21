# ADR 0058 – Queue expiry and consumer timeout policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Add optional `expires` and `consumer-timeout` settings to the ordinary
and operator queue policies in [ADR 0056](0056-queue-policies.md).
Schema 37 uses the same positive millisecond ranges as the corresponding
client arguments. For each timer take the smallest value supplied by
the client and the two winning rules. If nobody specifies a timer, a
queue has no idle deadline and deliveries use the listener timeout.
Replacing a rule removes omitted settings.

Keep the declaration bytes and explicit consumer timeout unchanged for
equivalence checks and AMQP management responses. Compute policy
values on queue creation and during the policy edit transaction. This
keeps pattern matching off the delivery path.

### Queue expiry

Apply [ADR 0027](0027-queue-expiry.md) to the effective duration.
Serialize policy changes with registration on the queue row. When
starting expiry on an existing queue, start the idle period at the
edit if no subscription exists. A subscription, including one pending
lease cleanup, keeps expiry suspended until removal. A change to a
running timer preserves elapsed idle time by shifting the deadline by
the difference between durations. A shorter duration can therefore
make the queue immediately eligible for deletion by maintenance.
Removing the last expiry setting disarms the deadline. A successful
redeclaration renews the effective duration, including when the client
omitted the expiry argument.

### Consumer timeouts

Store the minimum policy timeout separately from the explicit client
argument. Resolve the delivery timeout when reading the queue for a
claim. Apply [ADR 0036](0036-consumer-timeouts.md) to the resulting
value, including its lease recovery margin. Outstanding deliveries
keep their original monotonic deadlines, even after a policy change
or removal.

## Verification

PostgreSQL tests use synthetic claim times and compare idle deadlines
across rollback, renewal and policy changes. Wire tests cover bounds,
declaration equivalence, management inspection, restart, expiry after
AMQP 1.0 link closure and redelivery after timeout.
