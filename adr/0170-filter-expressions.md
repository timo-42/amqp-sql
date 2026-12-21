# ADR 0170 – AMQP property filter expressions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement a subset of [AMQP Filter Expressions, sections 4.1 and 4.2](https://docs.oasis-open.org/amqp/filtex/v1.0/csd01/filtex-v1.0-csd01.html)
on queue and [stream](0155-stream-selection.md) sources. Accept one
`amqp:properties-filter` (0x173) and one
`amqp:application-properties-filter` (0x174), separately or together.
Allow an optional stream offset in either case. All comparisons must
succeed. Decline the entire filter set if any part is unsupported.
Retain existing behavior for exact, topic and JMS filters.

For standard properties, compare the explicit `subject`, `to` and
`reply-to-group-id` fields via their [Basic headers](0063-message-addresses.md).
A missing subject does not fall back to the routing key. Application keys
are nonempty UTF-8 strings. Exclude the reserved routing keys CC and BCC,
annotation names starting with x- and the JMS namespace. Accept boolean,
signed and unsigned integer through i64::MAX, finite float and double,
string and symbol reference values. Use the existing selector numeric
promotion rules. Null references impose no test. String modifiers support
prefix, suffix and escaped ampersand. Percent and underscore are ordinary
characters in a filter map.

Compile directly to the existing [postfix format](0103-property-selectors.md)
using length-prefixed names and literals. Never construct selector source
or SQL. Keep the 255-byte limits on both the received map payload and
the compiled program. Inspect at most three outer entries with distinct
symbol names of at most 64 bytes. At most 63 nonempty key and value pairs
can fit in an inner map. Reject duplicate keys. The existing message
metadata, skip, retention and page limits apply. No schema change.

Store the three outer entries in properties, application, offset order,
omitting absent entries. Echo the negotiated set as map8. Use kind 5
in the durable source configuration. Preserve the original wire encoding
within each entry, including inner key order, for reattachment equality.
Changing an entry requires a new configuration.

## Verification

Generate map order, UTF-8 prefixes and suffixes, and signed integers.
Check program bytes, echo, stream position, duplicate keys, reserved
names, non-finite numbers and expansion beyond the program limit. Feed
the compiled program to the transport fuzz target's stack model and
measure the three-entry receiver. Exercise Proton and Pika with PostgreSQL
on classic, quorum and stream queues. Verify skipped entries, numeric
comparison across protocols, restart, reordered filters and refusal of a
changed configuration.
