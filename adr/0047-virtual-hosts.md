# ADR 0047 – Virtual hosts

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Dedicate each account listener and its fixed PostgreSQL pool to a single
virtual host. This lets SASL check the grant before receiving the host
in Connection.Open or Open. Existing listeners default to `/`. A client
that requests another host fails the Open check even if its account has
grants on both. Test mode remains confined to `/`.

At startup and reconnect, each database session resolves the configured
name and sets `amqp.vhost_id` to the numeric id. Check the id across pool
slots and reject changes on reconnect. Keep each session pinned for its
lifetime. Transaction pooling or resetting the session between operations
would discard this setting and is unsupported.

Schema 29 uses that id for grant reads, topology, publishing, delivery,
queue expiry and dead-letter routing. Offline SQL without a setting
defaults to `/`. Backfill pre-existing volatile reply addresses with the
root id and require the owning host for lookup and handoff. A PostgreSQL
role with direct write access remains trusted.

A PostgreSQL trigger maintains the queue count in the same transaction
as each insertion or deletion. Declarations lock the host before checking
the count against both the process limit and the optional stored cap.
Reject new queues at capacity with AQ506. Redeclaration does not consume
another slot. Lowering a cap does not evict existing queues. Count only
the selected host's dispatch rows when sampling queue metrics.

## Consequences

Multiple processes can share one database with separate listen addresses.
Connections, startup pools and admission limits are per process.
Partition reclamation and database statistics are shared. Run a listener
for each host that needs active expiry and dead-letter processing.
Account credentials and tags are global. Grants and permission revisions
are per host. Creation is idempotent and serialized against the host
limit. Host deletion and serving multiple hosts on one port remain open.

## Verification

The PostgreSQL queue tests run two listeners with identical resource
names and check grant changes, transactions, dead letters, Direct Reply-To
and cross-protocol recovery. The storage suite checks migration of an
existing reply slot, backfilled counts, contention for the last queue
slot and transaction rollback.
