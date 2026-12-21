# ADR 0057 – Alternate exchange policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Schema 36 supports ordinary and operator policies for the
`alternate-exchange` argument of named exchanges. The unnamed exchange
keeps its direct-to-queue semantics. A target must be a nonempty UTF-8
exchange name in the source virtual host. It may be created later.

Reuse the offline compiler, bounded matcher and precedence within each
class from [ADR 0056](0056-queue-policies.md). Store up to 64 exchange
policies per virtual host independently of the queue policy allowance.
The winning operator rule takes precedence over a client argument,
which takes precedence over the winning ordinary rule. Names are unique
within a class and resource type in a virtual host.

The database owner administers policies through the offline CLI.
As with other administrator-defined routes, a publisher needs write
access to the source. Explicit declaration arguments still require
read access to the source and write access to the target, even under
an operator override. The policy cannot grant clients direct access
to the alternate.

Preserve the client argument in the exchange row for redeclaration
checks. Store an override only where the effective target differs.
On a policy change lock the host as for topology mutation and resolve
up to 1024 exchanges in the same transaction. Reject a larger host.
Increment each changed source revision. A failed edit rolls back both
the policy and all affected routes. New declarations compute the
override while holding the same lock.

Use the effective name for the routing join and the index that finds
sources of a newly declared target. This retains the revision checks,
bounded cycle handling and missing-target semantics of
[ADR 0032](0032-alternate-exchanges.md). Publication does no pattern
matching. Queue and exchange policies use separate CLI commands.

## Verification

PostgreSQL tests check stale snapshots after policy changes and late
target creation, contention with declaration, the policy cap and
rollback on revision exhaustion. Wire tests cover both AMQP versions,
management declaration, local binding precedence, a cycle, restricted
accounts, operator overrides, restart and virtual host isolation.
