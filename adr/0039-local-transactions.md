# ADR 0039 – AMQP 1.0 local transactions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Offer `amqp:local-transactions` on coordinator targets. Follow
[AMQP 1.0 Part 4](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transactions-v1.0-os.html)
for declare, discharge and transactional state. Support one active local
transaction per connection across its sessions. Only the declaring link
may discharge it. [ADR 0135](0135-transactional-acquisition.md) extends
this capability to transactional acquisition on unsettled queue receivers.
Distributed and simultaneous transactions remain outside this capability.

Reserve one startup-allocated message slot on Declare. Its generation and
index form an eight-byte binary ID. Compare incoming IDs to the current
reservation on the same connection. Never interpret client bytes as a
pool handle. Send Declared only after the reservation succeeds and a
PostgreSQL transaction returns a confirmed commit. An empty discharge
uses the same database check.

## Publication and settlement

A transactional transfer receives a provisional outcome inside a
transactional-state carrying the same ID. Resolve destinations at send time,
including pinned queue identities and exchange revisions. Check the original
targets at commit. Schema 23 passes absolute expiry through the same append
functions used by ordinary transfers.

Stage dispositions in bounded link and slot order across a session range.
Keep the claim and delivery credit until the result is known. Discharge
uses the [single Sync batch](0038-channel-transactions.md) with a maximum
of 32 operations and one encoded message slot. Successful discharge
applies every staged operation atomically. Send any outstanding sender
settlements before the discharge outcome.

## Failure and cleanup

A failed transfer or incomplete delivery prevents successful commit.
On explicit abort, loss of a controlling link, or known commit failure,
discard publications. Release controller-settled deliveries in a separate
bounded database batch before replying. Leave unsettled deliveries
available for a new disposition. On an uncertain commit, resolve the
transaction ID before responding. If no definitive result is available,
drop the connection and let ordinary claim recovery handle remaining work.

Apply a 30-second monotonic deadline from declaration. A shorter delivery
deadline on an enlisted link also forces rollback. A transaction ID cannot
survive connection loss or reuse of the coordinator's slot.

[ADR 0084](0084-unsettled-deliveries.md) extends settlement to multiple
independent claims per link.

## Verification

Proton and raw-frame tests cover commit, abort, cross-session transfers,
stale IDs, pre-settled decode failure, settlement ranges, expiry, link loss,
a delivery timeout, multi-frame bodies and a deferred PostgreSQL failure.
The command codec has property tests, fuzz seeds and a benchmark.
