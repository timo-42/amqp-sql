# ADR 0052 – AMQP 1.0 topology management

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend the paired links in ADR 0051 with the
[RabbitMQ management paths and map fields](https://github.com/rabbitmq/rabbitmq-server/blob/v4.3.0/deps/rabbit/src/rabbit_amqp_management.erl).
Translate exchange PUT and DELETE and binding POST and DELETE into
bounded method bytes and use the AMQP 0-9-1 decoder, permission checks
and topology transaction. Reply with 204 and null after commit. Both
protocols observe the same exchange revisions and alternate names.

For GET on bindings require an exact source, one destination and a key.
Require the same source read, topic and destination write permissions
as for mutation. Check exclusive ownership for queue destinations. Fetch
at most 17 matching rows in one vhost snapshot. The extra row detects
overflow. Reject results above 16 rows, 1024 length-prefixed argument
bytes or the negotiated response budget with 413. Never return a prefix.

Each row contains a typed argument map and a location. Treat the location
as opaque. Percent-encode each component separately. Use the complete
canonical field table in hex as the argument token so equal routing keys
cannot cause deletion of a different predicate. Empty arguments yield
an empty token. Tokens from other servers are not portable. Binding
inspection supports the scalar types shared by the two protocols.

Queue PUT and GET report the effective queue type in the argument map.
This also gives clients a string key when the declaration has no other
arguments. Encode stored max priority as a signed long for compatibility
with the Go client. The broker still reports an empty leader and replica
list because it has no RabbitMQ cluster members.

## Verification

Generated locations round-trip arbitrary binary arguments, reserved
characters and both destination kinds. The management fuzz target
exercises malformed locations and untrusted result rows. Benchmarks
cover binding creation and lookup. PostgreSQL tests check commit failure,
permissions, exchange chaining, duplicate requests, typed predicates,
overflow and cross-protocol unbinding. Run the three upstream Go topology
test files on both conformance targets.
