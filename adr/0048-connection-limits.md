# ADR 0048 – Shared connection limits

- **Status** Proposed
- **Date** 2026-12-20

## Decision

An authenticated connection reserves one slot for its account across
virtual hosts and one for its host across accounts. PostgreSQL holds the
counts and optional limits. A null limit leaves admission to other
limits. Zero prevents new reservations. Lowering a limit leaves existing
connections in place. The per-process socket pool and the pre-authentication
budgets in [ADR 0041](0041-handshake-admission.md) still apply.

Extend the password check in [ADR 0042](0042-database-accounts.md).
The worker compares the derived value with the first verifier in
constant time. Only a match makes the grant revision eligible for
reservation. The second lookup still checks the current grant and
verifier. An invalid password, stale revision or full allowance produces
the ordinary delayed login failure. Never send SASL success before the
reservation commits. The reservation covers negotiation after SASL,
including the interval before the peer opens its virtual host.

Schema 30 stores a lease keyed by the noncycling broker instance ID and
the full connection token. Admission locks the host and then the account,
checks the grant under a shared lock, inserts the lease and increments
both counters in the same transaction. Releasing a reservation removes
the exact lease and decrements its counters once. Account deletion
retains the lease until disconnect or expiry. A replacement account
receives a different ID.

The grant review in [ADR 0043](0043-active-grant-revocation.md) carries
up to 63 token and revision pairs per query. Check the owning broker,
host, grant revision and expiry before renewing each lease. Only committed
renewals extend local authorization. A five-second monotonic authorization
deadline leaves a margin before the ten-second database lease expires.
Close processing releases the slot with the rest of the connection's
database cleanup. A lost session or an ambiguous commit can leave a
reservation until expiry. Each account broker reclaims up to 64 expired
leases on one host per pass, including hosts with no running listener.
Lock accounts in ID order within each pass.

## Consequences

The database performs a small write per live connection during review.
The CLI reports committed reservations, including pending handshakes and
leases awaiting cleanup. Test mode has no account and does not participate.
Stop older account listeners before migrating because they cannot renew
or enforce these leases.

## Verification

The queue suite tests both protocols, shared users across hosts, shared
hosts across processes, wrong passwords, zero limits, lowering and clearing
limits, orderly close and SIGKILL recovery. The storage suite exercises
upgrade, rollback, contention, duplicate cleanup, stale revisions, account
replacement and the 63-entry review and 64-entry expiry boundaries.
Credential properties, fuzzing and benchmarks exercise binary batch framing.
