# ADR 0049 – Shared channel limits

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Count an AMQP 0-9-1 channel or AMQP 1.0 session as one unit against
the account's shared channel limit. Links within a session do not
consume extra units. The per-connection negotiated channel maximum and
startup pool sizes remain independent bounds. A null account limit
allows any number within those bounds. Zero blocks new opens. Lowering
the limit keeps existing channels usable.

Schema 31 adds a counter to each connection lease from
[ADR 0048](0048-connection-limits.md) and a total and optional cap to
each account. An opening transaction locks the current connection lease,
increments the account count subject to its cap, checks the grant revision
and increments the lease count. Each connection has at most one outstanding
channel change. Hold the protocol response and suspend reads until the
transaction commits. Keep a database session available for cleanup when
the pool has spare capacity. If an open cannot obtain a database slot,
return a resource error on that channel or session.

For an AMQP 0-9-1 rejection, send Channel.Close with code 506 and the
failed Channel.Open method. Discard pipelined traffic until Close-Ok.
For AMQP 1.0, send Begin followed by End with
`amqp:resource-limit-exceeded`. Keep the channel mapping until the peer
answers End. Discard pipelined link traffic on the rejected session.
A missing response closes the connection after ten seconds. Neither
rejection acquires a unit, so its completion must not release one.

Finish outstanding delivery and subscription cleanup before releasing
an admitted channel. A client-initiated Close-Ok or End reply waits for
the release commit. An operation with unknown commit outcome closes the
connection. Replaying a delta could double-charge the account. Connection
cleanup subtracts the actual stored count, including after a crash.
Expired leases are still reclaimed in batches of at most 64.

## Verification

The client tests cover cross-protocol contention across hosts, concurrent
resource use, rejection and reuse, commit ordering, disconnect, stalled
End handshakes and crash recovery. PostgreSQL tests compare the counters
with a randomized model and exercise upgrade, concurrent opens, rollback,
underflow and stale grants. Transport properties and the AMQP 1.0 fuzz
target cover the rejection handshake. The transport benchmark includes
encoding the resource error.
