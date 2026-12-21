# ADR 0079 – Report AMQP 1.0 transport errors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

After SASL and the AMQP header exchange, consume a bounded frame before
responding to a channel outside the negotiated range. Check the channel
before dispatching to any link or session. Send Close with
`amqp:connection:framing-error` for that violation, Open on a nonzero
channel and a peer max-frame-size below 512.

Report performative encoding errors that escape link handling with
`amqp:decode-error`. During negotiation send our Open before Close.
Apply the existing closing deadline and release connection resources
through normal shutdown. Preserve immediate rejection of unsafe frame
sizes and offsets, the 512-byte pre-Open limit and SASL failure handling.

## Verification

Generate invalid channels before and after Open and check session state,
reply framing and the peer Close handshake. Exercise malformed Open and
Begin over TCP, include the error path in transport fuzzing and benchmark
an invalid channel. Run Broker-J Open, Begin and Transfer tests.
