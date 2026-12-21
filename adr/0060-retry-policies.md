# ADR 0060 – Delivery limit and dead-letter policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Schema 39 extends the ordinary and operator queue policies in
[ADR 0056](0056-queue-policies.md) with `delivery-limit`,
`dead-letter-exchange` and `dead-letter-routing-key`. Store the winning
settings in PostgreSQL at policy edit or queue creation. Preserve the
client arguments for inspection, authorization and redeclaration.

### Delivery limits

Use the smallest finite failure budget from the client and the two
winning rules. A value of -1 enables tracking with unlimited retries
when no finite limit applies. If all omit the field, restore the quorum
default of 20 or the classic default of untracked unlimited retries.
The immutable declaration stores a signed four-byte suffix after any
priority and single-active flags. The effective budget lives on dispatch.

Use [ADR 0034](0034-delivery-limits.md) to classify returns. A change
preserves the history of outstanding messages. Test the effective budget
on the next failed settlement or lease recovery under the dispatch lock.
Lowering it leaves existing deliveries in place. Voluntary returns still
succeed even at zero.

### Dead letters

Select one exchange and optional key as a pair. The operator override
takes priority, followed by the client declaration and the ordinary rule.
An empty exchange means the default exchange. An absent key preserves
the original routing key. A key requires an exchange in the same rule.
The database owner configures the policy route. The client still needs
the forwarding permissions in [ADR 0044](0044-resource-permissions.md)
for any explicit declaration.

Keep the declared route distinct from the policy override on the
source row. Create a source for a policy-only queue with the same
capacity as its outstanding delivery allowance. Retain the source
after clearing the policy so its pending pointers stay valid. Queue
deletion retains the cascading cleanup in [ADR 0035](0035-dead-letter-exchanges.md).

Update the selected route before trimming under a new length limit.
Staging a dead letter snapshots any policy override in the same transaction
that increments the pending count. An absent snapshot uses the immutable
declaration, including for entries from schema 38. Fetch and final
forwarding resolve the same target and key. Clearing or changing a rule
cannot redirect pending messages. An unavailable target therefore needs
its original exchange and bindings restored before the backlog can drain.
The final forward locks the virtual host against concurrent topology
changes while checking revisions and removing the pointer.

## Verification

A randomized storage model checks both queue types, declaration suffixes
and changes to either policy class. PostgreSQL tests cover recovery,
rollback, lock contention, pending capacity and eviction during an edit.
Wire tests cover voluntary and failed returns over both protocols,
operator precedence, inspection, pending destinations and restart.
