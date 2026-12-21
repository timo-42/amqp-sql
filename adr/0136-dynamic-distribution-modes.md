# ADR 0136 – Distribution modes on dynamic queues

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [dynamic node lifetimes](0087-dynamic-lifetimes.md) on both
Source and Target. Follow [AMQP 1.0 Messaging §3.5.9](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-node-properties)
and the [multiple field encoding](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-types-v1.0-os.html#section-composite-type-representation).
Accept a single symbol or a nonempty symbol array for
`supported-dist-modes`. Validate the whole map before interpreting
either standard property. Accept either order. Use the same scalar or
array rule for Open locales, Open, Begin and Attach capabilities,
terminus capabilities and Source outcomes. The default lifetime
remains DeleteOnClose.

A generated queue distributes each delivery to one consumer. Report
`move` in a one-element symbol array together with the actual lifetime
on creation and resume. This uses one fixed response per lifetime and
requires no additional per-link storage. Decline requests that include
`copy` or another unsupported mode with `amqp:not-implemented`.

For structurally valid maps, reject duplicate standard keys, empty mode
arrays, wrong property types and node properties on a static terminus
with `amqp:invalid-field`. Decline before submitting a database request.
Use the existing failed resume path for incompatible reattachments.
Keep structural decoding errors under [ADR 0079](0079-amqp10-transport-errors.md).

## Verification

Generate both link roles, both map widths, scalar and array encodings,
both key orders, all four lifetimes and mixed mode requests. Exercise
suspension and resume through the transport fuzzer and instruction
benchmark. PostgreSQL wire tests reuse the same session and handle
after failed requests and verify queue counts after each reply.
