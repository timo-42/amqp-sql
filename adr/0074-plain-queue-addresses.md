# ADR 0074 – AMQP 1.0 plain queue addresses

- **Status** Proposed
- **Date** 2026-12-20

## Decision

In addition to [explicit queue paths](0020-amqp10-queue-publishers.md),
accept a plain queue name as a sender target or receiver source. Retain
the exact UTF-8 bytes including percent signs. Limit names to 255 bytes
and reject empty names, NUL, slash and the reserved amq. prefix. Explicit
paths keep their existing decoding and missing-node behavior.

Require write permission for a sender and read permission for a receiver.
Only a peer with configure permission may create a missing queue. Without
configure permission, perform the ordinary lookup or subscription.
A plain attach to an existing queue preserves its settings. Keep the
same queue identity checks on subsequent transfers.

Schema 44 performs the first lookup, locks the active vhost on a miss
and rechecks the name before declaring a durable, nonexclusive classic
queue without auto-delete. Use the existing declaration routine to apply
policy, byte limits and queue quotas. The caller must stop older listeners
before migration. A receiver creates its queue and registers its
subscription in the same transaction. The usual commit gate applies
before a successful Attach or credit. An abandoned attach can leave a
durable queue. Reconnecting to the same name reuses it.

## Verification

Exercise literal names, invalid addresses and unchanged explicit paths
in the protocol tests, link fuzz target and publish benchmark. PostgreSQL
tests cover migration, rollback, quota, receiver-first creation, missing
permissions, existing queue settings and delivery after restart. The
pinned Qpid interoperability suite uses plain names for all shim pairs.
