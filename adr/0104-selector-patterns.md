# ADR 0104 – Selector patterns and ranges

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [typed selectors](0103-property-selectors.md) with LIKE for strings
and BETWEEN for integers. Each accepts an optional preceding NOT. BETWEEN
includes both signed 64-bit endpoints in the order written. The AND between
endpoints belongs to the range predicate.

Match the entire string by Unicode scalar value. A percent sign matches
zero or more scalars and an underscore matches one. An optional ESCAPE
literal must contain one scalar. It quotes the next scalar in the pattern.
Reject a dangling escape at Attach. Invalid UTF-8 in a Basic string yields
unknown even when a prefix already rules out a match.

## Representation and bounds

Schema 56 adds two instructions to the existing postfix program. B carries
two big-endian integers. W carries a length-prefixed pattern with bytes
FF and FE for percent and underscore wildcards. Neither byte occurs in
valid UTF-8. Escaped characters retain their literal bytes. Existing
registrations need no rewrite.

At registration, collapse adjacent percent tokens and build 256-bit masks
of positions for each literal and wildcard. Start with position zero active.
A percent can stay active while consuming a scalar or advance without
consuming one. A matching literal or underscore advances one position.
Skipping a percent once suffices because adjacent ones were collapsed.
Check the final position after consuming the entire value. Each match
takes at most 8192 scalar steps with no recursion or backtracking.

## Verification

Check generated operand bytes, malformed selectors and signed limits.
Exercise the parser through the AMQP 1.0 fuzz target and instruction
benchmark. Compare the database matcher with dynamic programming over
input prefixes. Test upgrades with a registered property filter and mixed
Basic and AMQP 1.0 deliveries, including unknown operands under NOT.
