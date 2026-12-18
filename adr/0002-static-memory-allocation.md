# ADR 0002: Allocate all memory at startup, no heap allocation afterwards

- **Status:** Accepted
- **Date:** 2026-12-18
- **Constrains:** [ADR 0001](0001-amqp-broker-backed-by-sql.md) (implementation approach) and
  [ADR 0005](0005-rust-on-linux.md) (language)

## Context

The broker sits on the critical path between users and the database. If it
fails, everything behind it stops. The usual ways a long-running server
becomes unstable are memory-related:

- unbounded growth (queues, buffers, maps) until the process is OOM-killed,
- allocation failure or latency spikes under load, exactly when the system
  is busiest,
- heap fragmentation over weeks of uptime,
- memory overcommit: the OS hands out memory lazily and the OOM killer
  strikes later, far from the cause.

AMQP lets clients create resources at runtime (connections, channels,
queues, bindings, consumers, messages of arbitrary size). Without hard limits,
any client can exhaust the broker.

## Decision

All memory the broker will ever use is **computed from configuration,
allocated and touched at startup**. After startup completes, the broker
performs **no heap allocation**. Every resource is drawn from a fixed-size
pool; when a pool is empty, the broker applies backpressure or refuses the
request with a protocol-level error. It never grows.

### Configured limits

Every runtime-variable quantity has a configured maximum. The broker refuses
to start without valid values (defaults are provided).

| Limit | Bounds |
|---|---|
| `max_connections` | connection slots (socket, state machine, read/write buffers) |
| `max_channels_per_connection` (0-9-1) / `max_sessions_per_connection`, `max_links_per_session` (1.0) | channel/session/link slots; also advertised as `channel-max` / `handle-max` |
| `frame_max` | per-connection read and write buffers; advertised as `frame-max` / `max-frame-size` |
| `max_message_size` | size of one message buffer (properties + headers + body); larger publishes are rejected (`406 PRECONDITION_FAILED` / 1.0 `amqp:link:message-size-exceeded`) and advertised as 1.0 `max-message-size` |
| `message_buffers` | number of message buffers shared by all in-flight publishes and deliveries |
| `max_vhosts`, `max_exchanges`, `max_queues`, `max_bindings`, `max_consumers`, `max_users`, `max_policies` | topology tables; declares beyond the limit fail with `resource-limit-exceeded` (`406`/`506` in 0-9-1, `amqp:resource-limit-exceeded` in 1.0) |
| `max_prefetch` / `max_link_credit` | upper bound on unacked deliveries per consumer; client values above it are clamped |
| `max_unacked_total` | delivery-tracking slots across all consumers |
| `max_name_len` (≤ 255), `max_header_table_size` | fixed-size name and argument storage |
| `db_connections` | database connection slots with their own preallocated buffers |
| `log_ring_size` | in-memory log buffer |

Per-vhost and per-user limits from ADR 0001 are subsets of these pools, not
additional memory.

### Startup sequence

1. Parse and validate configuration; compute the total memory budget and
   print it, broken down by pool.
2. Allocate every pool in one pass. If any allocation fails, exit with a
   clear error. Failing at startup is acceptable; failing later is not.
3. Pre-fault all pages (write to them, or `MAP_POPULATE`) and, where
   permitted, `mlockall(MCL_CURRENT | MCL_FUTURE)`, so memory is physically
   backed and cannot be swapped or lazily denied later.
4. Open database connections, run migrations, load topology and definitions
   into the preallocated tables.
5. Flip the global `startup_complete` flag, then start accepting
   connections.

Migrations, definition import and other admin CLI commands run before step 5
or in a separate process, so they may allocate.

### Backpressure instead of growth

| Pool exhausted | Behaviour |
|---|---|
| connection slots | accept and immediately close with `connection.close 530`/1.0 `amqp:resource-limit-exceeded`, or stop accepting |
| message buffers | stop reading from publishing sockets; send `connection.blocked` (0-9-1) and withhold link credit (1.0) until buffers free up |
| delivery slots | stop delivering until acks/settlements free slots |
| topology tables | reject the declare with a resource-limit error |
| database connections | requests wait in a fixed-size queue; when that is full, apply message-buffer backpressure |

Messages are never held in memory beyond their in-flight lifetime; the
database is the queue. Memory usage therefore does not depend on queue depth.

### Implementation rules

- **Data structures**: fixed-capacity pools, slabs and arenas indexed by
  integer handles; fixed-capacity open-addressing hash tables; intrusive
  free lists. No growable arrays, heap strings, boxed or reference-counted
  objects, standard hash maps, string formatting, or copies of heap objects
  on the hot path.
- **Strings**: names are stored in fixed-size inline buffers (AMQP short
  strings are ≤ 255 bytes).
- **Topic routing**: trie and header-match indexes are built from
  preallocated node pools sized from `max_bindings`.
- **I/O and runtime**: a fixed number of threads created at startup, each
  running an event loop over preallocated connection slots (readiness-based
  `epoll`/`kqueue`, or `io_uring` with registered buffers). No thread, task
  or coroutine spawned per connection, and no async runtime that allocates
  per task or per operation.
- **PostgreSQL**: an in-house client for the PostgreSQL wire protocol using
  preallocated buffers and prepared statements created at startup, unless
  an existing client is shown to meet this ADR.
- **SQLite**: exempt. The in-memory SQLite backend is test-only
  ([ADR 0001](0001-amqp-broker-backed-by-sql.md)) and may allocate freely.
  The rest of the broker must still not allocate when running on it.
- **TLS**: a TLS library that works with caller-provided buffers. Any
  remaining allocations inside the TLS stack (e.g. during handshakes)
  must be measured, bounded and documented as an explicit exception.
- **Logging**: structured records written into a preallocated ring buffer,
  drained by a dedicated thread. No formatting into heap strings.
- **Errors**: errors are plain codes/enums and static strings, never
  heap-allocated error objects, exceptions carrying formatted messages, or
  formatted text on the hot path.
- **Dependencies**: a new dependency on a runtime path must be shown not to
  allocate after initialization, or it is not used.

### Enforcement

- The binary hooks the allocator (a global allocator wrapper, or an
  interposed `malloc`) and checks `startup_complete`.
  - In tests and debug builds, an allocation after startup **aborts** with a
    backtrace.
  - In release builds it **counts and logs** the allocation (with call site
    where available) instead of aborting, so a missed path degrades into a
    bug report rather than an outage.
- CI runs the full integration and client-conformance suites (both protocols)
  against PostgreSQL with the aborting allocator. Runs on the SQLite test
  backend ignore allocations made inside SQLite.
- A soak test runs at pool saturation for an extended time and asserts zero
  post-startup allocations and constant RSS.

## Consequences

- Memory use is known before the first client connects and stays constant;
  the broker cannot be OOM-killed by client behaviour or queue depth.
- Overload turns into predictable backpressure and explicit protocol errors
  instead of latency spikes or crashes.
- Operators must size limits up front. Memory is reserved even when idle, and
  raising a limit requires a restart.
- Messages larger than `max_message_size` are rejected outright; there is no
  "large message" fallback.
- We give up much of the convenient library ecosystem (async runtimes,
  typical database drivers, formatting/logging libraries) and write our own
  event loop, likely a PostgreSQL client, pools and collections. This is significant extra work and must be tested
  thoroughly.
- Code review must check every change on a runtime path for allocations; the
  aborting allocator in CI is the safety net.
- The language decision must pick a language that gives full control over
  allocation, with no garbage collector or hidden runtime allocations, and
  lets the allocator be hooked for enforcement.

## Open questions

- Default values for each limit and the resulting default memory budget.
- Whether TLS handshake allocations can be eliminated or must stay a
  documented exception (alternatively: terminate TLS in front of the broker).
- ~~`io_uring` vs. readiness-based event loop~~: resolved by
  [ADR 0005](0005-rust-on-linux.md) (Linux only, `epoll` first, `io_uring`
  optional later).
