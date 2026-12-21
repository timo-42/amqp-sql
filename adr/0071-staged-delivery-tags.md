# ADR 0071 – Reject repeated transactional delivery tags before commit

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [ADR 0038](0038-channel-transactions.md) with an immediate 406
channel error when a Basic acknowledgement, reject or negative
acknowledgement specifies a tag covered by an earlier settlement in
the same transaction. PostgreSQL still validates outstanding deliveries
at commit. Staging neither settles a delivery nor releases credit.

Grow a list of eight-byte tag reservations backwards from the end of the
batch arena. The forward-growing PostgreSQL commands and reservations
share the configured message limit. Reject collisions with 506. Scan at
most 32 reservations. Positive entries represent individual tags and
negative entries cover every tag through their magnitude. A multiple
acknowledgement of tag zero records the current ceiling and may be
repeated. Rollback, commit and channel cleanup discard the cursor.
Only the forward bytes reach PostgreSQL. AMQP 1.0 transactions retain
their separate per-link enlistment checks.

## Verification

Compare mixed batches with a set of pending deliveries in property tests
and fuzzing. Benchmark a full batch of distinct tags. Exercise repeated
individual and cumulative settlements before commit, intervening
publishes, rollback, credit and deferred failures against PostgreSQL.
The Java InvalidAcksTx class observes the channel error before commit.
