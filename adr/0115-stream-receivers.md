# ADR 0115 – AMQP 1.0 stream receivers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use the [RabbitMQ stream offset source filter](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_amqp_session.erl#L5047-L5067)
to attach to the retained log in [ADR 0114](0114-retained-streams.md).
Each link receives its own subscription position. An unfiltered stream
receiver starts at the end of the log at registration, even when it
grants credit later. The offset filter selects a position once.
[ADR 0155](0155-stream-selection.md) adds an optional predicate on records.

Accept one filter with a symbol key of up to 64 bytes and the symbolic
descriptor `rabbitmq:stream-offset-spec`. Accept the strings or symbols
`first`, `last`, `next` and the existing relative intervals, nonnegative
AMQP integers through the signed bigint limit, and AMQP timestamps
in milliseconds from 0 through 2^53 − 1. Use the existing filter storage
to retain the original encoded value. Echo the key, descriptor and typed
value after registration commits. Require the same encoding for resume.
Reject unsupported values and stream positions on work queues. Never auto-create a missing plain queue for an offset request.

## Delivery

Use ordinary link credit and the stream's committed position. Carry the
offset through fragmented transfers and include it when checking the
peer's message size limit. Encode the authoritative position as the
[stream offset annotation](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_stream_queue.erl#L1408-L1415)
with symbol key `x-stream-offset` and AMQP long value. Skip any original
annotation with the same name. Leave stored headers intact. A stream
release frees the settlement slot without rewinding the subscription.
Pre-settled transfers use the same conversion and commit checks as other
queue sources. Readers can reattach at a saved position to replay.

## Verification

The generated Attach tests cover typed echo and invalid positions.
The AMQP 1.0 fuzz corpus and receiver benchmark exercise offset decoding
and annotation encoding. Proton and Basic clients share the same stream
in the PostgreSQL tests, including no-credit registration, multiple
readers, forged offsets, release, pre-settlement and large deliveries.
