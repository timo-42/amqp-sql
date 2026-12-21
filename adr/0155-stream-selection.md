# ADR 0155 – Filtered AMQP 1.0 stream receivers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [stream sources](0115-stream-receivers.md) with one exact
subject, topic subject or JMS selector. Apply the same predicates and
metadata limits as [queue receivers](0103-property-selectors.md). A
predicate alone starts at the tail on first registration. An optional
second filter specifies the initial stream position. A position on
a work queue still fails registration.

Accept either order and distinct symbol names. Normalize the predicate
to the first map entry and retain the encoded offset entry verbatim.
The predicate value and encoded offset entry share the existing 255-byte
buffer. Each filter name is limited to 64 bytes. Reject other combinations
and oversized maps before registering a reader. Check the complete reply
against the peer frame budget. Preserve the existing durable keys for
single filters. For a pair, set bit 3 on the predicate kind and prefix
its value with its byte length. Compare both entries on reattachment.
Decline any configuration exceeding the 336-byte storage budget.

Stop older listeners before migration to schema 74. Serialize the read
with retention and inspect up to 256 consecutive records by indexed
offset per database job. Check each arrival deadline independently.
Select the first true result. Return a link resource error on an
indeterminate metadata limit. No reader modifies retained messages,
reserves skipped positions or competes with other readers.

Commit the reader's progress even when a page has no match. For level 1
keep the earliest outstanding offset as the checkpoint. For level 2
advance the next unread position without modifying pending offsets or
the [transaction boundary](0154-interrupted-stream-acquisition.md).
The internal result code 206 means another page remains. Release the
temporary message slot and outstanding reservation, keep credit and
defer to the normal bounded scheduler. Complete a drain only at the
tail. Every subsequent job rechecks the lease, credit and retention.

## Verification

Generate both filter orders and validate normalized replies and durable
keys. Reject duplicate names, repeated kinds and excessive combined size.
Fuzz both orders and benchmark a selector with an offset. Compare two
readers to an offset model with rollback at each step, retention and
nonmonotonic arrival dates. Test Pika and Proton together, a drain over
a long unmatched prefix, oversized metadata, transaction rollback,
restart with an outstanding gap and a conflicting reattachment.
