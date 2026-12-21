# ADR 0053 – Anonymous SASL on the loopback test listener

- **Status** Proposed
- **Date** 2026-12-20

## Decision

The RabbitMQ Go client defaults to SASL ANONYMOUS. Offer this mechanism
alongside PLAIN only in AMQP 1.0 loopback test mode. Use the same guest
identity and authorization for the root vhost. The protocol caller must
explicitly supply the anonymous principal. Account and deny listeners
supply none, and credential extraction recognizes only PLAIN.

Keep the SASL frame bound, login rate limits, failure delay, handshake
deadline and Open checks. Accept an absent trace or up to 255 UTF-8
characters without controls within the 512-byte frame. Discard the trace
without logging or using its contents as credentials. Raw AMQP headers
continue to require SASL negotiation.

## Verification

Generated traces exercise both principal settings. The AMQP 1.0 fuzz
target includes a complete anonymous Init and the transport benchmark
measures login. Wire tests check the advertised mechanisms, successful
loopback login and rejection on both other listeners.
