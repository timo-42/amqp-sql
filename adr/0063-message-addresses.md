# ADR 0063 – Message addresses, groups and delivery annotations

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Preserve the original subject independently of the routing key in
[ADR 0023](0023-amqp10-exchanges.md). Only use it as the routing key
when the exchange target omits the key. A subject used as a key must
fit 255 bytes. A queue target or an explicit key permits longer subjects
within the converted property limit. The `to` field never redirects a
fixed target or changes authorization checks.

Extend [ADR 0022](0022-message-properties.md) with five Basic headers.
All count toward the same 256 fields and 4076 bytes. No schema change
is needed. Consumers using Basic can inspect and forward them.

| Header | Basic value | AMQP 1.0 property |
|---|---|---|
| `x-amqp-to` | UTF-8 long string | to |
| `x-amqp-subject` | UTF-8 long string | subject |
| `x-amqp-reply-to` | UTF-8 long string | reply-to outside the queue address space |
| `x-amqp-group-sequence` | unsigned 32-bit integer | group-sequence when nonzero |
| `x-amqp-reply-to-group-id` | UTF-8 long string | reply-to-group-id |

Continue to map queue replies to Basic reply-to and group ID to app ID.
Accept other integral Basic encodings within the unsigned 32-bit range
for the sequence. Reject conflicting reply addresses on conversion.
Reserve the five names against incoming message annotations. Existing
Basic headers with those names acquire the specified meanings on AMQP
1.0 delivery. As with other extension headers, only header exchange
predicates using the with-x modes can match these fields.

[AMQP 1.0 messaging section 3.2.2](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html)
defines delivery annotations between peers. Accept at most 256 entries
with symbol or ulong keys, validate nested encodings and require an
AMQP error for the reserved rejected key. No propagation capability
is negotiated. Consume these annotations at ingress and keep them out
of routing, storage and outgoing deliveries.
