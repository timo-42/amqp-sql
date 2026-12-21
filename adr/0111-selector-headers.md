# ADR 0111 – Standard JMS selector headers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Complete the six header names permitted in selectors by
[Jakarta Messaging section 3.8](https://jakarta.ee/specifications/messaging/3.1/jakarta-messaging-spec-3.1.pdf#page=45).
Keep the existing [JMSType subject mapping](0100-jms-type-selectors.md).
Use the message metadata visible to the AMQP 1.0 receiver, following the
[Broker-J filter implementation](https://github.com/apache/qpid-broker-j/blob/10.1.1/broker-core/src/main/java/org/apache/qpid/server/filter/JMSMessagePropertyExpression.java).
Names are case-sensitive. Ignore conflicting application properties even
when the corresponding header is absent.

| Name | Selector value |
|---|---|
| JMSPriority | Original unsigned priority as an integer, default 4. Queue scheduling may use a different priority. |
| JMSDeliveryMode | PERSISTENT for durable messages and NON_PERSISTENT otherwise. |
| JMSTimestamp | Creation time in milliseconds, default zero. The [Basic mapping](0022-message-properties.md) retains whole seconds. A timestamp outside the signed millisecond domain is present but incomparable. |
| JMSMessageID | Text form of message-id, null when absent. |
| JMSCorrelationID | Text form of correlation-id, null when absent. |

Decode both IDs using the [shared Basic representation](0062-message-identifiers.md).
Remove one valid string escape. Render unsigned integers in decimal and
UUIDs in lowercase with hyphens. Render printable ASCII binary bytes
directly except for backslash. Render other bytes and backslash as a
backslash, lowercase x and two lowercase hexadecimal digits. Invalid
reserved spellings remain literal strings. Preserve empty IDs.

## Storage and bounds

Schema 61 uses the existing property opcodes and name sets. Locate the
end of the Basic table from its bounded length, then inspect at most
seven fields from delivery mode through timestamp. Extract headers only
if referenced. The field table scan skips JMS-prefixed keys, reserved by
the compiler. A Basic ID is at most 255 bytes. At most 121 binary bytes
can be represented and each needs at most four output characters.
Existing subscriptions need no rewrite. Normal dispatch, ranked queue
selection and zero-TTL handoff use the same matcher.

## Verification

Generate property combinations across both flag bytes, including
conflicting table entries, defaults and oversized timestamps. Compare
typed IDs with a byte reference and test malformed Basic properties.
Check the compiler in property tests, the AMQP 1.0 fuzz target and the
instruction benchmark. Exercise schema upgrade, immediate handoff and
mixed Pika and Proton publishing on a quorum queue.
