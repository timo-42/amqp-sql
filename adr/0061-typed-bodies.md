# ADR 0061 – Preserve AMQP 1.0 body sections across protocols

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Keep the existing raw Basic payload for a single Data or binary AMQP
Value section without a footer. [ADR 0172](0172-binary-values.md) amends
the original conversion of both forms to Data on delivery.
For other supported bodies, reserve Basic type `amqp-1.0` and store
the wire bytes from the first body descriptor through the optional
footer. Keep the metadata mapping in [ADR 0022](0022-message-properties.md).
Basic consumers can forward the body and properties unchanged. A Basic
publisher using this type must supply valid encoded sections even if
the destination currently has only Basic consumers.

Accept one AMQP Value, one to 256 Data sections or one to 256 AMQP
Sequence sections. An optional final Footer must contain a map keyed by
symbols or ulongs. Require a body. Walk nested values with a fixed stack
of 16 parent containers. Validate constructors, lengths, item counts,
primitive encodings and section order. Treat application descriptors as
opaque and do not interpret map semantics or verify footer signatures.

Validate after complete transfer assembly, before routing a marked
Basic publish and before sending the first frame from storage. Continuation
frames borrow slices of the same encoded body. The marker is internal
to the Basic representation and adds no AMQP 1.0 message property.
Encoded section and footer bytes count towards stored body byte limits.
No schema change is required. Existing Basic messages using the reserved
type with incompatible payloads cannot be delivered to an AMQP 1.0 link.
