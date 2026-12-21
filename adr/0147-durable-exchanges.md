# ADR 0147 – Durable named exchange publishers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [publisher configuration durability](0146-durable-targets.md) to
[fixed named exchanges](0023-amqp10-exchanges.md). Require a durable
exchange without auto-delete or the internal flag. Apply the existing
exchange and topic permissions. Continue to require a complete empty
or absent unsettled map on a new connection.

Stop older listeners before migration. Schema 69 retains queue leases
and adds an exchange foreign key scoped by virtual host. Each row has
exactly one target. Queue and exchange publishers share the same name
namespace and configuration count limit. Deleting the exchange removes
its configurations. Keep the existing three-byte queue settings. For an
exchange append a selector byte, zero for subject routing or one for a
fixed key, followed in the latter case by 0 to 255 decoded key bytes.
A trailing slash selects an explicit empty key.

Resolve bindings afresh for each publication. Check the lease in the
graph append statement alongside the existing revision checks. Use
positive queue IDs and negated exchange IDs as lease check arguments
because the database sequences can overlap. Keep the IDs in storage
and routing snapshots positive.

For transactional sends return the lease generation in the first
exchange lookup. Retain it through all remaining graph lookups and
require it again at discharge. Lease loss or replacement rolls back
the entire batch. No transaction spans a wait for a client.

## Verification

Upgrade a live queue configuration from schema 68 and verify its
generation, mixed limits and separation from an exchange of the same
name. Exercise restart, key equivalence, changed bindings, takeover,
deletion and transactional routing through a second exchange. Generate
target settings, short buffers and guarded snapshot rows. Replay both
wire formats in fuzzing and instruction benchmarks.
