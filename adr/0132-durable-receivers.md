# ADR 0132 – Recover durable AMQP 1.0 receiver configurations

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0158](0158-durable-work-queues.md) adds level 2 recovery across
connections and restarts for work queues.

Implement [terminus durability level 1](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-terminus-durability)
with expiry policy `never` and zero timeout for existing durable,
nonexclusive queues without auto-delete. See [ADR 0152](0152-durable-stream-windows.md) for level 2 streams.
The peer repeats its Source on Attach. It may supply an empty unsettled map.
Delivery IDs, tags and credit belong to the live session. Apply the
existing suspension rules while a link remains in memory.

Use the virtual host, Open container ID and receiver name as the storage
key. Require 1–255 bytes for both names. Check read permission on every
registration and bind the configuration to the authenticated account ID.
The explicit test guest uses a null account. Deleting the account or queue
removes its configurations. The queue's database ID and a bounded,
versioned encoding of settlement modes, priority, maximum message size
and typed filter must agree. Channel and handle may change.

Schema 67 serializes creation per host. Limit saved configurations per
host to the listener's configured maximum consumers. Charge a live
consumer only for an attached or suspended registration. Commit the
configuration and ordinary expiring subscription together before the
successful Attach. A competing Attach cannot displace a live owner.
After expiry, replace the owner and token together. A late cleanup can
only affect its own lease. A peer closing Detach removes the configuration
in the cleanup transaction before the reply. End, timeout, transport loss
and broker shutdown preserve it.

## Streams

Save the first resolved position on creation. A pull advances the live
position and records the offset and subscription token alongside the
settlement tag. In the settlement transaction, checkpoint the oldest
remaining offset via the partial index, or the live position if none
remain. A rollback undoes both deletion and checkpoint. Cleanup removes
the subscription before retiring tags. Expired tags cannot advance the
checkpoint. A new lease starts at the saved offset clamped to retention.

The result permits replay after a gap in dispositions. Settling offsets
0 and 2 leaves the checkpoint at 1, so recovery can deliver 2 again.
A release follows [stream settlement](0115-stream-receivers.md).
Work queues continue to requeue outstanding deliveries through the
ordinary claim leases.

## Verification

Generate settlement modes, names, empty maps and Detach variants.
Exercise the configuration encoder in the transport fuzzer and instruction
benchmark. PostgreSQL wire tests cover a hole across restart, competing
connections, account isolation, broker death, lease takeover, queue
deletion, incompatible configuration and closing Detach.
