# ADR 0096 – AMQP 0-9-1 SASL negotiation

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [anonymous test login](0053-anonymous-test-login.md) to AMQP
0-9-1. Advertise ANONYMOUS after PLAIN and AMQPLAIN only on the explicit
loopback test listener. Use the same guest principal, trace validation
and authorization rules as AMQP 1.0. Check the mechanism even if the
peer ignores the advertised list. Never submit trace data to a password
worker. The default library constructor supplies no anonymous principal.

Advertise authentication_failure_close in the server capabilities.
After the SASL check, use the bounded field table validator to recognize
a boolean true directly inside the client's capabilities table. No client
property is interpreted during credential extraction. A failed login
receives Connection.Close with code 403 only if that capability was
negotiated. With missing, invalid or false capabilities, end the socket
without an AMQP reply. Both cases clear the input, count one authentication
failure and retain the existing minimum delay of 250 ms. Disarm reads
until the delay elapses. Keep vhost authorization failures separate.

## Verification

Run the Java SaslMechanisms class, Pika and Proton connection tests and
PostgreSQL login tests. Exercise disabled and enabled listeners, malformed
traces, credential extraction, nested capabilities, failure counters and
timing. The connection fuzz target runs both constructor configurations.
The AMQP 0-9-1 benchmarks cover both outcomes.
