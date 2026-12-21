# ADR 0043 – Active account revocation

- **Status** Proposed
- **Date** 2026-12-20
- **Extended by** [ADR 0044](0044-resource-permissions.md) for resource-specific grants.

## Decision

An account session on either protocol requires a periodically confirmed
grant. This extends [ADR 0042](0042-database-accounts.md). The loopback
restriction and full access to the root vhost remain in effect. TLS and
resource-specific permissions are separate work.

Schema 25 assigns a positive, unique, noncycling bigint revision to each
grant, including existing grants during upgrade. A trigger replaces the
revisions when the account name, salt or verifier is updated. Changes
become visible at commit. Revoking and granting again in one transaction
also changes the revision, so polling cannot miss that transition.
Deleting a user removes the grants. A rollback leaves existing grants
valid even if the sequence advanced.

Require both account ID and grant revision to match across asynchronous
password verification. Retain the pair on the connection. Each broker
independently scans successive pages of up to 63 connection slots,
targeting one sweep per second. Submit at most one review at a time,
using the same database capacity reservation as delivery claims.
PostgreSQL returns a nonnegative bigint mask of matching pairs for the
root vhost. Apply the committed result only to the original connection
generations. An explicit missing bit invalidates that session.

Revocation is asynchronous. A successful check authorizes work for up
to five monotonic seconds from query start. A busy database, timeout or
invalid result cannot extend that deadline. A late reply cannot revive
an expired session. During an outage this can disconnect legitimate
clients, which must authenticate again after recovery.

Send connection.close (320) or amqp:connection:forced on an idle open
connection when possible. Close the socket directly if writing a close
would interrupt an operation or partial frame. Previously submitted
operations may still commit. Normal disconnect cleanup and lease
recovery apply to unsettled deliveries.

## Verification

PostgreSQL tests exercise upgrade and rollback, rotation, deletion,
atomic revoke and regrant across two brokers, sparse connection pages,
isolation between accounts, unsettled redelivery and expiry under a
table lock. Admission and credential property tests, fuzz targets and
benchmarks cover grant deadlines and batched query framing.
