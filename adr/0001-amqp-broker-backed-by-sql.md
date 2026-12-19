# ADR 0001: Library + CLI implementing an AMQP broker backed by PostgreSQL

- **Status:** Accepted
- **Date:** 2026-12-18

## Context

We want AMQP messaging without operating a dedicated broker such as RabbitMQ.
Many deployments already run a SQL database; persisting messages there gives
durability, transactional guarantees and inspectability with standard SQL
tooling.

Existing AMQP clients and libraries must work unchanged, so the server has to
speak the AMQP wire protocol itself.

## Decision

Build a library and CLI that implement a **full AMQP server for both AMQP 0-9-1
and AMQP 1.0** whose state (exchanges, queues, bindings, messages) lives in
PostgreSQL. An in-memory SQLite backend exists for testing only. Both protocols operate on the same broker model and the
same stored data, so a message published over one protocol can be consumed
over the other.

The **only** external interface for messaging and management is AMQP over
TCP (and TLS). There is no HTTP API. The one exception is a read-only
observability listener (`/metrics`, `/health/live`, `/health/ready`) that
cannot change state; see
[ADR 0014](0014-observability-metrics-endpoint-no-traces.md).

The implementation language and platform are decided in
[ADR 0005](0005-rust-on-linux.md): Rust, Linux only.

### Components

1. **Library** (`amqp-sql`): both protocol codecs and their connection state
   machines, the protocol-independent broker core and the storage
   abstraction. Embeddable in other services.
2. **CLI** (`amqp-sql`): loads configuration, runs database migrations and
   starts the AMQP listener.

### Listener and protocol detection

Both protocols are served on the same port (default 5672, 5671 for TLS). The
server reads the 8-byte protocol header the client sends first and dispatches:

| Header | Protocol |
|---|---|
| `AMQP 0 0 9 1` | AMQP 0-9-1 |
| `AMQP 3 1 0 0` | AMQP 1.0 SASL layer, followed by `AMQP 0 1 0 0` |
| `AMQP 0 1 0 0` | AMQP 1.0 (only if anonymous access is allowed) |
| `AMQP 2 1 0 0` | AMQP 1.0 TLS upgrade |

Any other header is answered with the server's preferred header and the
connection is closed, as both specs require.

### Broker core

A protocol-independent core owns the model: virtual hosts, exchanges
(`direct`, `fanout`, `topic`, `headers`), queues, bindings, messages and
deliveries. Each protocol adapter translates its frames into core operations
(declare, bind, publish, consume, settle). Messages are stored in a neutral
format (properties, application headers, body) and converted on delivery to
the consumer's protocol, following the RabbitMQ 0-9-1 ↔ 1.0 property mapping.

### AMQP 0-9-1 scope

Full AMQP 0-9-1 as used by standard clients (RabbitMQ-compatible where the
spec leaves room):

| Class | Scope |
|---|---|
| `connection` | handshake, SASL `PLAIN`, tuning (frame max, channel max, heartbeat), close |
| `channel` | open, close, flow |
| `exchange` | declare (`direct`, `fanout`, `topic`, `headers`), delete, passive declare |
| `queue` | declare (durable, exclusive, auto-delete, server-named), bind, unbind, purge, delete |
| `basic` | publish, consume, cancel, get, ack, nack, reject, recover, qos (prefetch), return (mandatory) |
| `tx` | select, commit, rollback |
| `confirm` | publisher confirms |

### AMQP 1.0 scope

Full AMQP 1.0 (OASIS standard) transport and messaging layers:

| Area | Scope |
|---|---|
| Transport | `open`, `begin`, `attach`, `flow`, `transfer`, `disposition`, `detach`, `end`, `close`; heartbeats (idle timeout), multi-frame transfers, session windows, link credit |
| Security | SASL `PLAIN`, `ANONYMOUS`, `EXTERNAL` (TLS client certs); TLS |
| Links | sender and receiver links, durable link recovery, `drain` |
| Settlement | settle modes `settled` / `unsettled` / `first` for sender and receiver; outcomes `accepted`, `rejected`, `released`, `modified` |
| Messaging | full message format (header, delivery/message annotations, properties, application properties, data/sequence/value body, footer), filters (selectors, subject/routing-key filters) |
| Transactions | `coordinator` link, `declare` / `discharge`, transactional transfers and dispositions |

AMQP 1.0 has no exchange/queue model of its own, so node addresses map onto
the broker core using the RabbitMQ v2 address format:

| Address | Meaning |
|---|---|
| `/exchanges/{exchange}/{routing-key}` | publish to an exchange with a routing key |
| `/exchanges/{exchange}` | publish to an exchange, routing key taken from the message `subject` |
| `/queues/{queue}` | publish directly to a queue, or consume from it |

Topology management (declaring exchanges, queues and bindings) over AMQP 1.0
uses request/response management links in the style of the RabbitMQ AMQP 1.0
management API.

### Broker feature set

The broker is full-featured: it implements the RabbitMQ protocol extensions
and queue arguments that clients rely on, for both protocols wherever they
apply.

| Area | Features |
|---|---|
| Protocol extensions | publisher confirms, `basic.nack`, consumer cancel notifications, `connection.blocked`/`unblocked`, `authentication_failure_close`, exchange-to-exchange bindings, sender-selected distribution (`CC`/`BCC`), direct reply-to (`amq.rabbitmq.reply-to`), per-consumer and per-channel `basic.qos` |
| Default topology | default exchange, `amq.direct`, `amq.fanout`, `amq.topic`, `amq.headers`, `amq.match` per virtual host |
| Exchanges | alternate exchanges, internal exchanges, auto-delete |
| Dead-lettering | dead-letter exchange and routing key, `x-death` header, at-least-once dead-lettering |
| Expiry | per-message TTL, per-queue message TTL, queue expiry (`x-expires`) |
| Limits | `x-max-length`, `x-max-length-bytes`, overflow `drop-head` / `reject-publish` / `reject-publish-dlx`, delivery limit (poison-message handling) |
| Priorities | priority queues (`x-max-priority`), consumer priorities |
| Consumers | exclusive consumers, single active consumer |
| Queue types | `classic` and `quorum` semantics (both durable in the database), `stream` queues (append-only log consumed by offset, with retention by age/size) |
| Policies | policies and operator policies applying queue/exchange arguments by name pattern |
| Virtual hosts | multiple virtual hosts, isolated topology and data |
| Access control | users with password hashes, tags, per-vhost configure/write/read permissions (regex), topic permissions |
| Resource limits | per-vhost max connections/queues, per-user max connections/channels, memory/disk-style flow control driven by database health |

Virtual hosts, users, permissions and policies are stored in the database and
administered through the CLI (there is no HTTP management API). The CLI can
also import and export definitions in the RabbitMQ definitions JSON format.

Retention: a message in a classic or quorum queue is deleted once it is
acknowledged, dead-lettered or expired. Stream queues keep messages until
their retention policy removes them.

### Delivery semantics

Delivery is at-least-once for unsettled deliveries: a delivered message stays
leased to its channel or link until acked/accepted; on nack/reject with
requeue, `released`/`modified`, or when the channel, link or connection
closes, it becomes available again. Pre-settled deliveries (0-9-1 `no-ack`,
1.0 `settled`) are at-most-once.

### Storage

- A storage trait in the library abstracts the backend.
- **PostgreSQL**: the only production backend. Multiple broker instances may share one
  database. Each queue's dispatch is owned by one instance through a lease
  and reads messages with a cursor; space is reclaimed by truncating or
  dropping partitions; `LISTEN/NOTIFY` is only a wake-up hint backed by
  polling. See [ADR 0010](0010-postgresql-usage-invariants.md).
- **SQLite (in-memory)**: test-only backend for fast unit and integration
  tests without a PostgreSQL server. It is single-instance, not durable, and
  exempt from [ADR 0002](0002-static-memory-allocation.md) and
  [ADR 0003](0003-acknowledge-only-committed-state.md). The broker refuses to
  start with it unless explicitly run in test mode.
- Schema is managed by versioned migrations shipped with the library.
- Replies that promise durability (confirms, transaction commits, 1.0
  `accepted`) are sent only after the database commit; see
  [ADR 0003](0003-acknowledge-only-committed-state.md).

### Implementation approach

- Write the AMQP 0-9-1 frame codec in-house (it is small and fully
  specified).
- For AMQP 1.0, evaluate existing Rust crates for the type system and frame
  codec before writing one (they must work without `alloc`, see ADR 0005); the connection, session
  and link state machines are implemented in this project either way.
- Libraries for I/O, database access, TLS and logging are chosen together
  with the language, subject to the constraints of
  [ADR 0002](0002-static-memory-allocation.md).

## Consequences

- No separate broker to operate; the database is the single stateful
  dependency.
- Any AMQP 0-9-1 client (e.g. `pika`, `amqplib`, the RabbitMQ Java and .NET
  clients) and any AMQP 1.0 client (e.g. Qpid Proton, Azure
  Service Bus / Event Hubs SDKs in generic mode, the RabbitMQ AMQP 1.0
  clients) can connect without changes.
- Messages cross between protocols, so the property mapping must be lossless
  where possible and documented where it is not.
- Every message is a database write, so throughput and latency are bounded by
  the database and will be well below an in-memory broker. The target is
  moderate workloads where durability and simplicity matter more.
- Implementing two full protocols is a substantial amount of work;
  conformance must be verified against real client libraries for both.
- Broker behaviour (routing, ordering, acks, errors) must be identical on
  both backends so SQLite tests are meaningful; the conformance suite runs
  against PostgreSQL as the reference.

## Out of scope

- HTTP management API and UI (AMQP and the CLI are the only interfaces; the
  read-only observability listener of ADR 0014 is not a management API).
- Other protocols RabbitMQ supports via plugins (MQTT, STOMP, the native
  stream protocol).
- Erlang-cluster concepts (nodes, mirroring, federation, shovel); horizontal
  scaling comes from multiple broker instances sharing one PostgreSQL
  database.
