# ADR 0098 – Close on a corrupt AMQP 1.0 frame prefix

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend [transport error handling](0079-amqp10-transport-errors.md) after
Open. When the eight-byte frame prefix has an invalid size, data offset
or frame type, return a single Close with
`amqp:connection:framing-error`. Never allocate for or read the claimed
body. The next frame boundary cannot be trusted. Enter Done immediately,
run the existing cleanup for links, transactions and quotas, flush the
reply under the existing deadline and disconnect. A peer that has already
sent more bytes may observe a TCP reset.

Preserve immediate disconnection for corrupt prefixes during SASL, before
Open and during shutdown. For an invalid channel on a well-framed input,
continue to consume the bounded frame and support the peer Close handshake.

## Verification

Generate oversized lengths through the maximum uint and check that short
output leaves the connection state unchanged. Include an oversized prefix
in transport fuzzing and benchmarking. Test invalid lengths, offsets and
types on TCP with no body. With two outstanding deliveries, check that
both are available for redelivery after the terminal reply.
