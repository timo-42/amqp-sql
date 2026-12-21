# ADR 0022 – Cross-protocol message properties

- **Status** Proposed
- **Date** 2026-12-20

## Context

Queue publishers and consumers share one PostgreSQL message row. A receiver
can use either protocol, including after requeue. In particular, ADR 0014
requires byte-preserving propagation of trace context.

## Decision

Store the supported property subset in the existing Basic property block.
Decode AMQP 1.0 sections in wire order after the last fragment. Borrow the
binary body and write properties into the idle reply buffer. The runtime
copies both into the database request before reusing either buffer. The
converted properties must fit the 4076 bytes available in a minimum Basic
content header frame. The configured message limit applies to both the
incoming encoding and the stored properties plus body.

Map durable and priority to delivery mode and priority. Map string IDs,
content type and encoding, user ID, group ID and queue reply addresses
to their Basic counterparts. Store creation time in whole seconds,
discarding subsecond precision. A missing group sequence and zero have
the same meaning here. Preserve the existing redelivery indicator.

Reserve Basic header names beginning with `x-` for symbol-keyed message
annotations. Other names map to string-keyed application properties.
Support up to 256 unique fields across both maps. Preserve the encoded
bytes of UTF-8 strings, binary data and floating point values. Use the
Pika signed and unsigned 64-bit tags `L` and `l` respectively. Expand
compact integer representations before storage. Reject ambiguous keys,
unsupported fields and nested values before submitting a publish.

On delivery, validate the table before sending the first transfer. Bound
the reconstructed section prefix to 8192 bytes and skip reconstruction
once the offset reaches the body. If conversion fails, detach the link
and requeue the original delivery.

## Verification

The transport property test frames arbitrary binary and floating point
headers across varying transfer boundaries and compares the resulting
Basic block byte for byte. The PostgreSQL suite uses Proton and Pika to
check trace context, requeue, property types and oversized publishes.
The AMQP 1.0 fuzz target and benchmark exercise the converter.
