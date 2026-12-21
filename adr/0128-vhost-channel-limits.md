# ADR 0128 – Shared virtual host channel limits

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [account channel limits](0049-channel-limits.md) to virtual hosts.
Each authenticated AMQP 0-9-1 channel or AMQP 1.0 session occupies one
unit on the user and one on the host. A host limit spans users and broker
processes. Test-mode guest connections have no account leases and retain
their process limits.

Schema 66 adds `channel_count` and nullable `max_channels` to
`amqp.vhosts`. Upgrade under the migration transaction with writes to the
lease table excluded. Count all stored lease channels, including expired
leases awaiting cleanup. Stop older listeners before migration.

Lock the active host, the connection lease and the user in that order.
Check both caps before admitting the channel. The grant check and all
counter changes share the transaction. Closing a channel never requires
spare quota. Retiring a lease subtracts its recorded channels even if the
account was deleted. An expiry sweep releases at most 64 leases from one
host and updates the host totals once. A failed transaction leaves all
three counts unchanged.

Use the existing protocol responses and commit fences from ADR 0049.
A zero cap denies all new opens. Lowering a cap does not evict existing
channels. The CLI accepts `off` to remove a cap. Transfer finite caps as
the amqp-sql extension `max-channels` under the vhost limits in
[definitions](0112-topology-definitions.md). Missing or unlimited settings
preserve local limits and conflicting finite values abort import.

## Verification

Compare lease, account and host totals with a randomized admission model.
Exercise contention between users, migration rollback, upgrade with active
and expired reservations, deletion and replacement of a user, bounded
sweeps and duplicate cleanup. Open channels and sessions over both protocols
and separate listeners sharing a host. Check denial, reuse, isolation of a
second host, commit failure, crash cleanup and definitions round trips.
