# ADR 0112 – Offline topology and policy definitions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use the multi-vhost [RabbitMQ definitions format](https://www.rabbitmq.com/docs/definitions)
for offline transfers of named topology, permissions and policies. Keep administration in
the CLI. Only this process builds a JSON tree or invokes psql. It reads a
single document from stdin or writes one to stdout.

Export in one PostgreSQL snapshot. Include vhost names and limits, user exchanges,
named shared queues, bindings between transferable resources, policies and
operator policies. Exclude built-in exchanges, exclusive, generated and
dynamic queues, messages and account credentials. Include resource and
topic grants for existing accounts as described in [ADR 0113](0113-permission-transfer.md).
Export declared arguments independently of their effective policy values.
For field tables whose AMQP type tags or order would be lost in JSON, add
the hex payload as `amqp_sql_arguments`. Check its decoded fields against
the public arguments before accepting it. Reject unrepresentable values.

Read the vhost limits object used by the
[RabbitMQ definitions exporter](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_definitions.erl)
and the [vhost-limits parameter](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_vhost_limit.erl).
Write both forms for finite limits. Apply caps before declaring queues.
An absent or unlimited setting cannot remove a local cap. Conflicting
finite caps fail the transaction. Only explicit administration can relax
limits already set on the destination.

Import in dependency order. Bound the document to 8 MiB and 32,768 records.
Use the protocol declaration codecs, binding canonicalization and offline
policy compiler. Send data as hex via COPY. Check the original document
for duplicate keys inside the transaction. Apply the same schema and
durability checks as account administration, lock the vhost catalog and
call the broker's existing SQL functions. Equivalent declarations may
repeat. Reject unsupported nonempty sections, policy conflicts and failed
declarations. Only report success after COMMIT completes.

## Verification

The PostgreSQL wire tests restore into a fresh database twice, compare
exports, check typed redeclaration and route through an exchange chain.
Conflict tests compare state before and after a rejected import. Property
tests cover field values and queue settings. The definitions fuzzer and
instruction benchmarks exercise the bounded table conversion.
