# ADR 0160 – Durable receiver administration

- **Status** Proposed
- **Date** 2026-12-20

## Decision

An abandoned [durable receiver](0158-durable-work-queues.md) can retain a
log partition indefinitely. Allow the PostgreSQL administrator to inspect
and remove individual offline configurations through the offline CLI.
Use the same database credentials, schema checks, deadlines and commit
settings as account management. No listener or schema changes are required.

List 32 configurations per host in primary key order. Read one extra
key to determine whether there is another page. Encode both components
in hex to preserve arbitrary byte sequences across JSON and shell
arguments. Each page has its own snapshot. Deleting the last visible row
does not invalidate the cursor. Return the owner and subscription token
as decimal strings to preserve all 64 bits. Limit each indexed work lookup
to nine rows to detect a violation of the eight-delivery limit.

Serialize removal with Attach on the virtual host and lock the saved
configuration by host and exact owner and token. Reject missing or
replaced generations, any remaining registration including one awaiting
expiry cleanup, and live or inconsistent claims. Check outstanding work
under the dispatch lock. Reuse the source deletion trigger to return
parked messages and restore ready counters in the same commit. Removing
a stream receiver loses its checkpoint and pending offsets. Stream records
remain subject to normal retention. A future Attach can create a fresh
configuration. Never retry an uncertain commit automatically.

## Verification

Run the receiver_admin PostgreSQL tests for binary pagination across
deleted keys, malformed arguments, host isolation, live and replaced
registrations, lock timeout, inconsistent claims, deferred failure,
redelivery with byte accounting, repeat removal and stream retention.
