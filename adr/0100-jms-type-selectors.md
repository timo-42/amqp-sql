# ADR 0100 – JMS type selectors on AMQP 1.0 receivers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Accept the Apache selector descriptor `0x0000468c00000004` and the symbols
`apache.org:selector-filter:string` and `apache.org:jms-selector-filter:string`.
Follow the [Broker-J AMQP 1.0 implementation](https://repo.maven.apache.org/maven2/org/apache/qpid/qpid-broker-plugins-amqp-1-0-protocol/9.2.0/qpid-broker-plugins-amqp-1-0-protocol-9.2.0-sources.jar)
in JMSSelectorFilterConstructor and MessageMetaData_1_0. Match the
case-sensitive identifier `JMSType` against the outbound message subject,
including the [routing key fallback](0064-exact-subject-filters.md).

Support a single equality or inequality comparison with a quoted string
in either order, or `JMSType IN (...)` and `JMSType NOT IN (...)` with a
nonempty list of strings. Keywords ignore ASCII case. A doubled quote
represents a literal quote. Keep the 255-byte expression limit and 64-byte
filter name limit. Decline unsupported syntax at Attach. Echo the original
expression and name with the numeric descriptor after registration commits.
Retain the expression for resume checks.

## Storage

Compile to a tag, a negation byte and length-prefixed literals. The tag
begins with FF, which cannot begin a valid UTF-8 topic expression. The
existing compiled subject filter path accepts this encoding. Exact filters
remain byte comparisons. Schema 53 extends the generated program compiler
in place and keeps old topic masks valid. Validate all lengths, the flag
and the 85-iteration limit before storing a set of hex keys. No user text
is executed as SQL. Check membership once per candidate, inverting for
inequality and negative membership. Share the existing bounded
[dispatch window](0066-ranked-filters.md), including limits on subject
size, skipped entries and priority levels.

Keep the final commit after all migrations in the runtime's SQL assembly.
All versions share the advisory lock, local timeouts and rollback boundary.
Run migration with older listeners stopped.

## Verification

Exercise the descriptor forms, quoted strings, syntax rejection and
maximum size in the transport model, fuzz corpus and benchmark. Compare
PostgreSQL membership against a byte-string reference set. Verify a
failure at version 53 rolls back version 52, then retry twice. Use Proton
selectors with both publishing protocols on a quorum queue and verify
that skipped deliveries retain first-delivery status.
