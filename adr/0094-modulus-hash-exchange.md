# ADR 0094 – Modulus hash exchanges

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Follow [RabbitMQ's modulus exchange](https://github.com/rabbitmq/rabbitmq-server/blob/v4.3.0/deps/rabbit/src/rabbit_exchange_type_modulus_hash.erl)
for both protocols. Schema 51 adds the exchange kind and permits binding
arguments. Each distinct binding contributes one slot. The key and arguments
identify a binding for redeclaration and removal but never filter messages.

Read up to the configured binding bound plus one from the same snapshot
as the exchange revision. Reject overflow before choosing a destination.
Sort exchanges before queues, then by UTF-8 bytes within the vhost, so
database identities, collation, and insertion order cannot change the result.
Equal slots lead to the same destination.

Compute Erlang phash2 on the ordered list of binary routing keys, including
distribution keys. Use the low 27 bits modulo the slot count. The broker
handles up to 17 keys of at most 255 bytes each, with fixed size scratch
space. Arithmetic wraps only inside the hash. An empty set takes the usual
alternate path. Pass one selected record to graph traversal and retain
revision validation at append or transaction commit.

## Verification

The protocol tests compare every supported key length with OTP 29 results.
Regenerate the fixture from the repository root with Erlang installed.

```sh
erl -noshell -eval 'ok=file:write_file("crates/protocol/src/postgres/phash2.bin", << <<(erlang:phash2([list_to_binary(lists:seq(0,N-1))])):32>> || N <- lists:seq(0,255) >>),halt().'
```

The PostgreSQL property test varies the number of slots. The PostgreSQL
fuzz target exercises arbitrary records and key lists, and the benchmark
covers ordinary and maximum key inputs. Integration tests exercise migration,
declaration, repeated bindings, cross-protocol selection, restart and commit.
