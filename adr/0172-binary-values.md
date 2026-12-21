# ADR 0172 – Binary AMQP Value sections

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend [body conversion](0061-typed-bodies.md) to preserve the distinction
between a single Data section and an AMQP Value containing binary data.
Proton exposes this distinction through the inferred flag, including for
empty payloads.

Keep the raw bytes in the Basic body. For a single binary Value without
a footer, set the Basic boolean header `x-amqp-binary-value` to true.
Charge the 22-byte entry and any new four-byte table length against the
existing conversion limits. Reserve the key against AMQP 1.0 message
annotations and Modified updates. Do not emit it as an annotation.

On delivery, only a Basic boolean true selects a binary Value. Other
field types may occur on previously stored messages and leave the
default Data encoding in place. The existing Basic type `amqp-1.0`
takes precedence for encoded sections, footers and omitted bodies.
Both raw binary forms use the same binary32 length and transfer limits.

No schema change is needed. Old unmarked bytes still produce Data.
A Basic forwarder must keep the header to preserve the distinction.
Applications that already used this name for a true boolean will see
their raw payload delivered as a binary Value.

## Verification

Generate short and wide binary encodings and compare the entire
reassembled message. Check exact property capacity, reserved keys and
legacy field types. Exercise empty and fragmented bodies directly and
through Basic forwarding with Proton, Pika and PostgreSQL. Include a
binary Value in the decoder corpus and instruction benchmarks.
