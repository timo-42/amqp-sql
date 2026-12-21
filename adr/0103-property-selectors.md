# ADR 0103 – Typed application-property selectors

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [JMS selectors](0100-jms-type-selectors.md) with case-sensitive
application-property names. A name starts with an ASCII letter, underscore
or dollar sign. Remaining characters may also include decimal digits.
Reserve selector keywords, JMS-prefixed names other than JMSType and the
Basic distribution keys CC and BCC. Keep the existing meaning of JMSType
even if a message contains an application property of the same name.

Support quoted string equality, inequality and list membership, boolean
equality and inequality, and comparisons to signed 64-bit decimal integers.
IS NULL includes absent and explicitly null values. IS NOT NULL includes
present non-null values even if their type is unsupported for comparisons.
Do not coerce strings, booleans and numbers into one another. A missing,
null or incompatible operand yields unknown. Preserve this third value
through AND, OR and NOT and deliver only on true.

Keep the [subject set compiler](0101-boolean-selectors.md) for expressions
it can represent. Otherwise emit postfix instructions with length-prefixed
identifiers and strings and big-endian integers. Use the same iterative
parser and precedence rules. Limit the expression and generated program
to 255 bytes each. A parse or capacity failure declines the filter before
registration. The broker never interpolates a selector into SQL.

## Storage

Schema 55 reserves selector mode 2 for postfix programs. Validate
instructions and stack effects when generating the stored program.
Collect referenced keys and precompute literal sets. Evaluate at most
250 instructions over a stack of at most 64 nullable booleans. Existing
programs and registrations retain their semantics without a rewrite.

Decode the [Basic table](0022-message-properties.md) once per predicate
program and candidate. Inspect at most 256 entries and skip compound
values by length. Use hex keys and strings for byte equality including
embedded zero bytes. Decode integer widths and signedness explicitly.

Use the same predicate for idle probes, competing registrations, the
locked claim and [zero-TTL handoff](0089-zero-ttl-handoff.md). Preserve
the [ranked window](0066-ranked-filters.md) and never project message
bodies into that window. Limit property selection to 8192 bytes of Basic
metadata per entry. Oversized entries signal a resource limit before
claim. Leave them available to other consumers. The immediate handoff
requires a definite match.

## Verification

Compare generated instructions for reversed comparisons and typed values.
Fuzz and benchmark application predicates. Test signed and unsigned Basic
integers against a reference, malformed programs, unknown truth values,
old registrations across migration and immediate handoff. Exercise
competing Proton receivers on priority queues, mixed Basic and AMQP 1.0
publishers on quorum queues and recovery of an oversized entry via Basic.
