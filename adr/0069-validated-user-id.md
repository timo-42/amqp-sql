# ADR 0069 – Validated publisher user IDs

- **Status** Proposed
- **Date** 2026-12-20
- **Extends** [ADR 0022](0022-message-properties.md) and [ADR 0042](0042-database-accounts.md)

## Decision

Apply the [validated user ID](https://www.rabbitmq.com/docs/validated-user-id)
check to client publications in both protocols. A publisher may omit
the property. When present it must equal the authenticated username
byte for byte. Reject an empty value, a different spelling or an
arbitrary binary identity. Never substitute the username for an omitted
property. Application headers with similar names carry no assurance.

Keep a bounded copy of the login name in the connection slot after the
second account lookup validates the verifier and grant revision. Reuse
the existing 255-byte name representation. The loopback test listener
uses `guest`, including for [anonymous login](0053-anonymous-test-login.md).
[User tags](0046-user-tags.md) remain administrative metadata. No tag
grants impersonation.

Check Basic properties before the publish can enter a transaction or
reach PostgreSQL. Return channel error 406 on a mismatch. For AMQP 1.0,
check the converted Basic properties before sender routing, including
direct queue sends and pre-settled transfers. Detach the offending link
with `amqp:unauthorized-access` and mark any associated transaction for
rollback. Do not log either identity in rejection messages.

Preserve the stored identity on delivery, requeue and dead-letter
forwarding. A consumer publishing a new message must use its own name
or omit the property. Older database contents retain their original
values and cannot be retroactively authenticated.

## Verification

Property tests vary all Basic property flags and binary user IDs, including
empty values and truncated sequences. The publish fuzz target checks user
ID extraction against property validation and the instruction benchmark
covers an application header, user ID and app ID together. PostgreSQL tests
exercise connection slot reuse, mismatches, metadata tags, anonymous
sessions, both transaction protocols, cross-protocol delivery and forwarding
to a dead-letter queue consumed by a different account.
