# ADR 0107 – AMQP 1.0 Modified message annotations

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Apply message annotations from a Modified outcome to the affected
queue copy. Replace fields with identical names and retain the other
fields, including application properties and trace context. Use the
[existing Basic mapping](0022-message-properties.md) for symbol keys
beginning with `x-` and scalar values. Reject duplicate keys, distribution
changes, edits to mapped AMQP properties, retry counters and death history.

Convert once per disposition into the connection's reply scratch buffer.
Keep those bytes until all ordinary settlements have used them. For
[transactions](0039-local-transactions.md) copy the encoded query and
values into the bounded batch. Apply them only on successful discharge.

## Storage

Schema 58 adds an optional merged Basic property block to each outstanding
delivery. Lock dispatch before changing the claim. Inspect each of the
two tables once, with at most 256 entries per table and 256 in the result.
Bound the patch and merged block to 4076 bytes and check the message size
including its body. If the merge fails, roll back settlement. A capacity
failure on an ordinary delivery cancels the link with a resource error.

Use the merged block on every subsequent claim. Keep the original log,
the size charged to it and all sibling copies unchanged. Subject and
application-property filters still use the original metadata because
updates cannot change those fields. Preserve the overlay through lease
recovery and [link-specific exclusions](0106-undeliverable-here.md).

A deferred delete trigger copies the final merged properties into any
[dead-letter pointer](0035-dead-letter-exchanges.md) for that sequence.
This includes delivery-limit removal in the same transaction. The worker
uses these properties when adding death history. Ordinary removal releases
the overlay along with the outstanding row.

## Verification

Compare randomized encoded tables with a reference merge. Check malformed
fields, duplicates, reserved keys, table and byte limits, schema upgrade
with a held claim, rollback and storage accounting. Exercise a settlement
range, fanout isolation, commit and abort, link suspension, broker restart,
dead-letter forwarding and both wire and storage overflow paths. Fuzz and
benchmark a full window of annotated settlements.
