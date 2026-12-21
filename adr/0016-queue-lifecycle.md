# ADR 0016 – Queue lifetime and subscription ownership

- **Status** Proposed
- **Date** 2026-12-20

## Context

A queue name can be reused immediately after deletion. Multiple broker
processes can serve the same virtual host. A consumer waiting for credit
must learn about deletion even if another broker handles the request.

## Decision

Store active subscriptions in PostgreSQL under a process incarnation and
a generation-checked consumer token. Each registration references one
queue identity. Registration and renewal take a no-key-update
lock on the queue to serialize exclusive-consumer checks. Dispatch takes
a key-share lock before using the queue identity. Deletion takes an exclusive row lock,
checks live registrations for `if-unused` and checks ready messages for
`if-empty`. The registry also supplies the consumer count in declare replies.

Cancellation and channel shutdown remove registrations in the transaction
behind their replies. Probes refresh a 60-second lease once fewer than 30
seconds remain. If the broker disappears or cannot refresh a lease in time,
the registration stops counting and the old subscription loses access.
Background maintenance reclaims at most 64 expired registrations per
transaction. It alternates with partition maintenance on idle sessions.

An auto-delete queue survives until it has had a push consumer. Removing
the last live consumer by explicit cancellation or channel cleanup deletes
the queue in the same transaction. On lease expiry, cleanup removes the
queue once the last batch of expired registrations is gone. While only
expired registrations remain, new consumers cannot revive the queue.
Lock the vhost before the queue and recheck the queue identity under lock
before using its name for deletion. This protects a replacement with the
same name from delayed cleanup. A pull via `basic.get` creates no
registration and cannot trigger auto-deletion.

An exclusive queue belongs to the broker incarnation and generation-checked
connection token that declared it. All channels of that connection share
access. Other connections may route messages to it. Queue operations check
the owner and lease under a row lock. Declaration serializes with topology
changes on the vhost, checks the queue count against the configured limit
and sets ownership in the creation transaction.

Renew the connection's exclusive queues every 20 seconds with a 60-second
lease. An expired lease cannot be renewed. On graceful connection close,
release ownership by deleting those queues before sending close-ok. On
socket loss attempt the same cleanup immediately. If cleanup cannot run
or the process crashes, each lease sweep collects one expired exclusive
queue by id after rechecking expiry under lock. A retry from a previous
connection cannot delete a queue recreated by a different owner.

Purge advances the dispatch cursor under the publish lock, retaining live
delivery leases and their byte charges. Deletion removes the queue, bindings
and dispatch state atomically. Keep unsettled receiver and tag identities
through the original delivery deadline so a late settlement can succeed
without touching a replacement queue. Later deletes collect up to 256
expired identities each. These records carry no payload or partition pin.

## Wire cost and verification

Clients learn about server cancellation through the AMQP 0-9-1
`consumer_cancel_notify` capability. Its field costs 25 bytes in
`connection.start` (one length byte, 22 key bytes, the boolean type and
value). This is the only extension to the 196-byte handshake scenario
budget in ADR 0015 B4. The eight-write budget stays unchanged. Check the
client capability after authentication and send `basic.cancel` with
no-wait on a missing registration. Clients without the capability receive
a channel error.

The protocol tests check the capability, handshake budget and wire
encodings. The storage and Pika suites check lock contention, expiry,
rollback, reclamation, name reuse and cancellation across two processes.
Further work includes periodic cleanup of retired tags and
configurable registration timeouts.
