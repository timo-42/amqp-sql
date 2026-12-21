# ADR 0055 – Queue metadata and logical broker identity

- **Status** Proposed
- **Date** 2026-12-20

## Decision

The AMQP management client expects queue inspection to preserve application
arguments and to report a leader and member list. The
[upstream Go queue tests](https://github.com/rabbitmq/rabbitmq-amqp-go-client/blob/v1.6.0/pkg/rabbitmqamqp/amqp_queue_test.go)
exercise placement, priority, limits and application fields together.

Schema 34 assigns one UUID to the logical broker in the singleton schema
row. Listeners sharing a database verify that identity and vhost across
the entire pool. On reconnect, reject a different UUID even when the
database name and vhost number match. The UUID identifies the store and
does not authenticate a peer. A backup restored for failover retains it.

Report the sole member as the leader and sole entry of the replicas array
in queue PUT and GET replies. Use the RabbitMQ node naming convention
`rabbit@amqp-sql-<UUID in uppercase hex without separators>`. This replaces
the empty values in ADRs 0051 and 0052. The member represents the logical
broker backed by PostgreSQL. It does not imply per-process queue replicas
or any PostgreSQL replication arrangement. The supported leader locators
`client-local`, `balanced` and `random` all select that single member.

Both AMQP protocols accept application keys outside the reserved `x-`
namespace. Require nonempty UTF-8 keys without NUL. Keep the existing
validation for operational fields. Reject other reserved extensions and
compound application values. Accept the scalar types shared by the wire
adapters. Sort by key and reject duplicates. Bound these fields, including
the locator, to 16 entries and 256 encoded Basic table bytes. The 12
operational fields keep their own bounds.

Store the canonical metadata on the queue row separately from its
compact settings and compare it on active redeclaration. The original
declaration transaction includes metadata and exclusive ownership.
Existing queues acquire empty metadata. Deletion frees it. Inspection
validates stored fields, order, lengths and types before encoding them
into the fixed 1536-byte argument buffer. The response still obeys the
single-transfer limit. Stop older listeners before migration.

## Verification

Generated tests check ordering, duplicates, size limits and typed binary
values. Fuzz targets exercise declarations and stored metadata. The
database benchmark covers both encoding directions. Wire tests compare
PUT with GET after restart, redeclare via Pika, reject conflicts, verify
cleanup on reuse and simulate reconnect to a different store. Storage
tests cover upgrades with pending messages and failed declaration rollback.
