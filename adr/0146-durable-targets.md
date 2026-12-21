# ADR 0146 – Durable AMQP 1.0 queue publisher configurations

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement [terminus durability level 1](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-terminus-durability)
for queue Targets with expiry policy `never` and timeout zero. Use the
existing [durable receiver](0132-durable-receivers.md) identity model
with separate publisher and receiver namespaces. Require an existing
durable queue without exclusive ownership or auto-delete. Do not create
a missing queue implicitly. Dynamic addresses, reply slots and exchange
targets are ineligible.

Schema 68 stores one configuration per virtual host, container ID and
publisher name. Check write permission, authenticated account, queue
identity and settlement modes. The configuration is three bytes containing
version 1 and the two modes. Allow handles and delivery counts to change.
Serialize creation under the host lock and bound the number of saved
publisher configurations per host by the configured consumer limit.
Deleting a queue or account cascades to its saved configurations.

Only return Attach and credit after committing the configuration and
a 60-second lease. Renew live leases every 20 seconds, including while
the link is suspended. Key the lease by broker incarnation, connection
generation and link slot. Reclaim expired leases on demand. A clean
closing Detach deletes the configuration under the live owner's lease
before replying. Connection cleanup clears only matching owners.
On clean session End use the same bounded suspension as connection-close
targets. Keep the existing settlement deadlines on the live connection.
After disconnect, recover the configuration with an omitted or empty
unsettled map. Level 2 recovery of outcomes across connections is pending.

## Publication

A durable publish checks the target lease under a shared row lock in
the same statement that appends the message. An expired or replaced
owner cannot publish. Ordinary queue publishes retain their existing
ten-parameter statement. A staged local transaction validates the lease
at routing time and stores the acquisition transaction ID (xid8) from
the target row. Renewal preserves this generation. At discharge require
the same live lease and generation in the append statement. Any mismatch
aborts the entire batch, even when the new publisher uses the same slot,
queue and name. No lock is held while waiting for the client.

Validate the binary queue array before retaining it. Require a zero-
dimensional empty array or up to 17 strictly increasing positive bigint
IDs with lower bound one. A guarded result must include the pinned queue
and a normal full transaction ID.

## Verification

Generate settlement modes, handles, client maps, lease result codes,
transaction IDs and routing arrays. Exercise both codecs in the fuzzers
and instruction benchmarks. Test migration from 67, idempotency, admission
limits, locking, restart, account isolation, permission changes, takeover
after process death, renewal during suspension, stale publications, queue
deletion and failed Attach or Detach commits. Check transaction rollback
on lease expiry and slot reuse, including an earlier ordinary publication.
