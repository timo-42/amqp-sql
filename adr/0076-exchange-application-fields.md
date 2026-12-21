# ADR 0076 – Exchange application fields

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Follow the Java client exchange equivalence tests for AMQP 0-9-1.
Allow nonempty UTF-8 application keys without NUL. Validate the entire
table, including nested values and duplicate top-level keys, within
the existing 2048-byte and 256-field bounds. Only alternate-exchange and
x-prefixed extensions participate in exchange argument equivalence.
Keep their storage and routing rules from ADR 0054. Binding tables and
queue declarations retain their own equivalence rules.

## Verification

Vary ordinary fields alongside extensions, duplicates and the alternate
in the canonicalization property test. Redeclare over PostgreSQL with
arrays, nested tables and omitted fields and check extension conflicts.
