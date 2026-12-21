# ADR 0157 – Recover a partially received delivery

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0158](0158-durable-work-queues.md) adds level 2 recovery across
connections and restarts for work queues.

Accept Received in a receiver's Attach unsettled map. Validate both
mandatory fields as uint and ulong, including the zero encodings. Follow
the delivery-tag 2 example in [AMQP messaging, delivery
recovery](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#section-delivery-state)
and use the [full replay path](0151-receiver-payload-replay.md). A null
state on the resumed Transfer means replay from the beginning. The peer
can ignore the prefix it has already received. The reported position
never drives indexing, memory reservations or credit. A progress entry
cannot override a pending terminal outcome. Apply these rules to both
suspended links and [durable stream windows](0152-durable-stream-windows.md).

Extend [suspension](0085-receiver-suspension.md) to a clean non-closing
Detach during an outgoing queue or stream delivery with a live unsettled
ID and no active acquisition credit. Keep the claim, original deadline
and ID available for session dispositions. Release the message slot and
drop the fragment deadline. The claim deadline and the 30-second
suspension limit continue to apply. A partial pre-settled delivery,
an already settled fragment or active acquisition credit still requires
closing Detach. Explicit link-detach expiry still prevents suspension.

Clear the old fragment position on reattachment. Require fresh Flow and
check the complete map before replay. A settled ID no longer appears
in the map. A replay uses the same tag and a new session delivery ID.
Reread the record through the normal lease and retention checks. A work
queue still requires the original live session for claim recovery.
No migration or additional per-link storage is needed.

## Verification

Generate short and wide maps, section positions, wrong field types,
serial rollover and partial terminal outcomes. Exercise a full Received
map and a one-frame interruption in the transport fuzzer and instruction
benchmark. Wire tests use a single message slot, publish while detached,
compare both payloads and check the claim identity. Also cover malformed
progress, closed Detach, pre-settled delivery, settlement during suspension
and a durable stream reconnect.
