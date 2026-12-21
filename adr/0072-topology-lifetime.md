# ADR 0072 – Exchange auto-deletion and declaration compatibility

- **Status** Proposed
- **Date** 2026-12-20

## Decision

An auto-delete exchange becomes eligible for deletion when it loses
its last outgoing binding. Incoming bindings do not keep it alive.
A newly declared exchange with no bindings remains available. A missing
binding or endpoint makes unbind a successful no-op after authorization.
A request for exclusive ownership of an existing shared queue fails with
405. Other declaration mismatches retain the existing checks.

Schema 43 handles unbind, explicit exchange deletion and queue removal
under the vhost lock from [ADR 0017](0017-exchange-routing.md). Start
with the distinct sources that lost bindings. Increase the revision of
surviving sources. Delete incoming edges to newly empty auto-delete
exchanges, collect their distinct sources and remove the empty exchanges.
A surviving source may lose another destination in a later iteration.
Only a real edge removal starts another round. An intact cycle survives
while breaking its last path can remove every exchange in that cycle.

Use the 1024-exchange bound from [ADR 0057](0057-exchange-policies.md)
and one final check for survivors. Every continuing iteration removes
at least one exchange. A limit failure aborts the transaction with 506.
An interrupted transaction rolls back every revision, binding and
deletion together. Stop older listeners before migration.

For Basic queue and exchange declarations, remove CR and LF after UTF-8
validation and before resource checks. Keep an originally empty name's
existing protocol meaning. Reject a nonempty name made entirely of line
breaks. Prevent normalized queue names from bypassing the reserved prefix
check. Use a single 255-byte scratch area. Routing keys, binding arguments
and AMQP 1.0 names keep their original bytes.

## Verification

Compare randomized mixed graphs with a fixed-point model. Exercise shared
targets, detached cycles, deletion through a queue, late rollback and
stale routes in PostgreSQL. Verify active and passive declarations, name
permissions and explicit routing keys on the wire. The PostgreSQL codec
properties, fuzz target and benchmark cover declaration normalization.
