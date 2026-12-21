# ADR 0110 – Floating-point message selectors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [integer arithmetic](0109-selector-arithmetic.md) with decimal
and scientific literals and floating-point application properties.
Use [Jakarta Messaging section 3.8](https://jakarta.ee/specifications/messaging/3.1/jakarta-messaging-spec-3.1.pdf#page=45)
for literal syntax and numeric promotion. Keep the existing 255-byte
input and program limits. An approximate literal contains a decimal
point, an exponent or both. Parse it as a finite binary64 value. Reject
overflow and nonzero literals that round to zero at Attach.

## Storage and evaluation

Schema 60 adds instruction X with eight big-endian bytes. Validate its
width and exponent during registration. Keep floating-point bytes as
hex in the JSON program and in the table of selected properties. Decode
the sign, significand and exponent directly, including subnormal values.
This preserves the original bits independently of the PostgreSQL
`extra_float_digits` setting. Existing integer comparisons and ranges
also accept floating-point fields without rewriting subscriptions.

Track integer and floating-point operands in parallel arrays sharing
the 64-slot stack index. Promote each binary operation to the wider
operand kind in order of int, long, float and double. Convert integers
directly to the selected precision to avoid rounding twice. Promote
the two comparisons of a range independently.

A NaN or infinity property is present for IS NOT NULL and unknown for
numeric comparisons. Division by zero and [PostgreSQL floating-point
range errors](https://www.postgresql.org/docs/16/datatype-numeric.html#DATATYPE-FLOAT)
produce unknown for the affected operation. Other branches retain their
normal three-valued logic. The original property bytes remain available
to consumers.

## Verification

Round-trip generated finite literals through the compiler and check
the postfix stack during fuzzing. Measure compilation of a mixed
expression with subnormal and maximum finite bounds. Compare binary
decoding against a host reference across random bit patterns, signed
zero and the exponent limits. Check mixed-width rounding at a binary32
midpoint and verify that an overflow does not discard an OR branch.
Exercise subscription migration and mixed AMQP 0-9-1 and 1.0 delivery.
