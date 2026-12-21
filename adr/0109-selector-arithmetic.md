# ADR 0109 – Integer arithmetic in message selectors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [typed selectors](0103-property-selectors.md) and
[ranges](0104-selector-patterns.md) with arithmetic on both sides of
comparisons and in all three operands of BETWEEN. Follow the integer
subset of [Jakarta Messaging section 3.8](https://jakarta.ee/specifications/messaging/3.1/jakarta-messaging-spec-3.1.pdf#page=45).
Group with parentheses. Unary signs bind most tightly, followed by
multiplication and division, then addition and subtraction. Binary
operators at the same precedence associate to the left. A hyphen
between identifiers denotes subtraction.

Use 32-bit signed operations for signed byte, short and int properties,
unsigned byte and short properties and literals in signed int range.
Other integer operands widen an operation to 64 bits. Use exact numeric
intermediates in PostgreSQL, truncate division toward zero and reduce
every result to its signed width before the next operation. Unsigned
64-bit fields keep their full magnitude for direct comparisons.
Missing fields, incompatible types and division by zero yield unknown.
Bare property equality and inequality also compare two strings or two
booleans. Floating-point arithmetic remains unsupported.

## Representation and bounds

Preserve both legacy encodings when they suffice. On the fallback path
use an iterative operator stack of at most 255 entries. At a boolean
operand, try an arithmetic comparison before consuming a grouping
parenthesis. A failed trial leaves the output cursor unchanged. At most
255 operand starts can each inspect up to 255 bytes. Limit the whole
postfix program including its header to 255 bytes.

Schema 59 validates the numeric runs during registration. D loads a
length-prefixed property, N loads eight signed big-endian bytes, ~ negates
and the four binary operations use their ASCII symbols. The terminal
codes q, l, g, m, M and R encode equality, less, greater, at most, at
least and inclusive range respectively. Negated comparisons reuse boolean
NOT. Require exactly two operands at comparison or three at range end.
Each run becomes one boolean instruction. Keep the two stacks separate,
each with at most 64 values. The shortest numeric load takes three bytes
and each binary reduction takes one, so even a maximally deferred valid
expression fits. Extract requested property values and width hints in
one bounded scan. Earlier registrations remain readable without rewriting
subscriptions.

## Verification

Generate signed literals and check precedence, grouping and invalid
syntax. Fuzz both stacks and measure compilation instructions. Compare
PostgreSQL results with a signed integer reference, including overflow,
promotion, division by zero, unknown values and malformed programs. Verify
migration with registered filters. Select across Basic and AMQP 1.0
publishers on a quorum queue and verify that skipped messages retain
their first-delivery status.
