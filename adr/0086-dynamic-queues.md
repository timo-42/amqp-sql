# ADR 0086 – Link-owned dynamic queues

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Accept a dynamic AMQP 1.0 Source or Target without an address, durability,
timeout or filter. Use DeleteOnClose when no lifetime is supplied and
recognize its numeric and symbolic descriptors in the lifetime-policy
field. Reject other lifetime requests. Preserve the existing volatile
direct-reply source.

Generate a reserved queue name from the PostgreSQL broker instance and
a checked, increasing 64-bit counter. Test configure and read or write
permissions on that name before submitting a declaration. Return a
/queues/ address so lookups cannot implicitly recreate a deleted node.
The ordinary vhost quota, queue contents, routing and access rules apply.
A second connection can use the queue with its own permissions.

Schema 45 pins the queue identity to the creating broker incarnation,
connection token and link slot. Create the non-durable queue and ownership
row in one transaction. For a Source include the subscription in that
transaction. Send the address and grant credit only after commit. If a
peer suspends a link, retain its queue through the bounded suspension
from [ADR 0085](0085-receiver-suspension.md). Reattach to the same node
using the link name even when its handle changes.

On closing Detach or End, delete the queue through the normal queue
cleanup function before acknowledging teardown. Connection cleanup
covers all its dynamic nodes. Reuse the 20-second renewal schedule and
60-second lease of exclusive queues. A sweep checks one expired dynamic
node at a time and rechecks its identity and lease under lock. An
explicit queue deletion cascades to its lifetime record. Late cleanup
cannot delete a new queue that happens to have the old name.

## Verification

A transport property checks generated names, both roles, both map
widths, lifetime descriptors, unsupported policies and handle reuse.
The transport fuzz seed and benchmark exercise both link lifecycles.
PostgreSQL tests cover migration, admission, permissions, failed commit,
delivery across protocols, session End, socket loss and lease expiry.
Broker-J DeleteOnClose checks visibility from a separate connection and
the distinction between suspension and closure.
