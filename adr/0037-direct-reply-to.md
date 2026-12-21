# ADR 0037 – Direct Reply-To

- **Status** Proposed
- **Date** 2026-12-20

## Context

RPC clients can avoid creating a durable queue for every connection.
[Direct Reply-To](https://www.rabbitmq.com/docs/direct-reply-to) allows
loss of a reply, including when a requester is slow or disconnects.
Requesters and responders may use different broker instances.

## Decision

Register one volatile address per requester channel or link. PostgreSQL
generates a UUID suffix at registration. Scope registration and cancellation
by instance, connection generation, channel and consumer generation.
Renew the 60-second lease during polling and sweep abandoned addresses in
bounded batches. A reconnect always gets a new address.

On AMQP 0-9-1 require automatic acknowledgment and a consumer on the same
channel as the request. Expand the Basic reply-to property while assembling
the header, before receiving body frames. The original property order and
private routing keys stay intact. Reject a request that no longer fits the
slot. Allow a declaration of the pseudo-queue and use declarations of
generated addresses as liveness checks. A mandatory reply to a stale
generated address is still routed.

For AMQP 1.0 accept a settled dynamic source with the
`rabbitmq:volatile-queue` capability, link-detach expiry, no durable state,
no supplied address and zero timeout. Return the generated queue address
in Attach after commit. A responder can attach a sender to that address
while its registration is live.

## Storage and failure behavior

Schema 21 uses an unlogged registration table and one in-flight pointer
per address. Default-exchange routing offers replies in the publisher
transaction. Skip a locked, expired or busy registration. A reply is eligible
for at most two seconds, subject to any shorter message expiry. A receiver
without AMQP 1.0 credit drops replies on its next probe. Each successful
claim clears the pointer before any delivery bytes are sent. Lost commit
responses use the existing transaction status check.

Reply payloads use unlogged append-only partitions on the message sequence.
Prepare and drop them with the corresponding durable log ranges. A pending
reply cannot pin a partition. A committed reply may be lost on disconnect,
overload, partition reclamation or crash. Bytes can remain on disk until
range reclamation. This implementation uses a single transient handoff
between instances and differs from a strictly zero-buffer transport.

## Verification

Pika and Proton tests exercise both requester protocols, cross-instance
delivery, mandatory stale replies, cancellation, reuse and deferred commit
failure. Storage tests cover visibility, rollback, duplicate addresses,
expiry and range reclamation. Generated tests, fuzz seeds and instruction
benchmarks cover Basic expansion and AMQP 1.0 source negotiation.
