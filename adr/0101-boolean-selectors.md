# ADR 0101 – Boolean expressions over JMS type selectors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Combine the [type predicates](0100-jms-type-selectors.md) with NOT, AND
and OR in decreasing precedence. Accept parentheses and TRUE and FALSE
constants. Reject malformed operands and unsupported fields even in a
branch whose result could be ignored. Keep the 255-byte UTF-8 input limit.

Use an iterative operator stack with at most one entry per input byte and
64 operand slots. The shortest operand is four bytes. A predicate tests
membership in a finite set of subjects or its complement. Assign a bit
to each distinct quoted literal, sharing the bit across predicates.
A list item needs two quotes and a separator or closing parenthesis,
so 85 bits suffice. Reserve the high bit of a 128-bit mask for all other
subjects. Boolean operations evaluate all these possibilities at once.
The subject always has a value through the routing key fallback.

When the high bit is set, store only the excluded subjects. Otherwise
store only those included. Compact the length-prefixed literals in place.
Simple comparisons and lists retain the original encoding. Schema 54
extends the compiler to accept zero entries for a constant result.
The selection window, topic programs, ordering and per-message membership
check are unchanged. Existing registrations require no rewrite.

## Verification

Compare grouping, precedence, inversion and repeated values against a
direct truth table. Exercise invalid syntax and a 255-byte nested
expression, and benchmark and fuzz the expression compiler. Verify both
empty sets across migration. Run competing Proton receivers on a
priority queue, including an unsatisfiable selector, and check delivery
order and first-delivery status.
