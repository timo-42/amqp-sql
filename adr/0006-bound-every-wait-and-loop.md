# ADR 0006: Every wait has a deadline, every loop has a bound

- **Status:** Accepted
- **Date:** 2026-12-18
- **Extends:** [ADR 0002](0002-static-memory-allocation.md), which bounds
  memory. This ADR applies the same idea to time and work.

## Context

ADR 0002 rules out unbounded memory, but a broker can still hang without
running out of memory. It can wait forever for a peer that is gone, spend all
its time on one connection, or loop on data it never expected. Public
incidents and server guidance point to the same causes again and again:

- **Dead peers are not noticed.** An idle TCP connection without keepalive
  never sees that its peer is gone. With unacknowledged data in flight,
  Linux retransmits for about 15 minutes before it gives up, and zero-window
  probes ignore keepalive
  ([Cloudflare](https://blog.cloudflare.com/when-tcp-sockets-refuse-to-die/)).
  PostgreSQL clients report the same 15–17 minute hangs after network loss,
  which is why `tcp_user_timeout` was added to libpq
  ([pgsql-hackers](https://www.postgresql.org/message-id/E1hCf39-0000wm-TJ@gemulon.postgresql.org)).
- **Slow clients hold slots.** A slowloris client sends one byte just before
  each idle timeout fires, so a timeout that resets on every byte never
  fires. Defenses use absolute deadlines and minimum data rates
  ([Apache `mod_reqtimeout`](https://httpd.apache.org/docs/2.4/mod/mod_reqtimeout.html)).
  RabbitMQ closes connections that do not finish the handshake within 10 s
  ([networking](https://www.rabbitmq.com/docs/networking)).
- **Clients that never read.** If a client stops reading, the server's write
  side fills up. NATS closes a client that misses its `write_deadline`
  ([NATS](https://docs.nats.io/reference/config/write_deadline)).
- **Database waits with no end.** PostgreSQL's `statement_timeout`,
  `lock_timeout` and `idle_in_transaction_session_timeout` are all off by
  default
  ([docs](https://www.postgresql.org/docs/current/runtime-config-client.html)).
  A DDL statement waiting for a lock blocks every query queued behind it.
  This caused 15 s of downtime at
  [GoCardless](https://gocardless.com/blog/zero-downtime-postgres-migrations-the-hard-parts/)
  and a multi-hour outage at
  [Joyent Manta](https://tritondatacenter.com/blog/manta-postmortem-7-27-2015).
- **Consumers that never ack.** A delivery left unacked forever keeps the
  message and its delivery slot. RabbitMQ added `consumer_timeout` (default
  30 minutes) for this
  ([consumers](https://www.rabbitmq.com/docs/consumers)).
- **Unbounded loops and recursion.** TigerBeetle's
  [TIGER_STYLE](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md)
  ("put a limit on everything") and NASA/JPL's
  [Power of Ten](https://en.wikipedia.org/wiki/The_Power_of_10:_Rules_for_Developing_Safety-Critical_Code)
  require every loop to have a fixed upper bound and forbid recursion.

## Decision

**Every state that waits for something external has an armed deadline.
Every loop, retry and graph walk has a fixed upper bound taken from
configuration. Nothing waits or iterates without limit.**

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| D1 | Every connection slot is in exactly one state, and every state except "free" has an armed timer. Entering a state without arming its timer is an assertion failure. | debug assertion on every state transition; simulation |
| D2 | Pre-open deadlines are **absolute** and measured from when the state was entered. They do not reset when bytes arrive. One deadline each covers: protocol header received, TLS handshake done, SASL done, `connection.open`/`open` done. | test with a client sending 1 byte/s: it is closed at the deadline |
| D3 | An open connection is closed when no frame arrives for 2× the negotiated heartbeat (0-9-1) or idle timeout (1.0). The broker enforces a minimum heartbeat it accepts, and sends its own heartbeats even when the database is stalled. | test with a silent peer; test where the database is stalled |
| D4 | Every socket (clients and PostgreSQL) has `SO_KEEPALIVE`, `TCP_KEEPIDLE`/`KEEPINTVL`/`KEEPCNT` and `TCP_USER_TIMEOUT` = idle + intvl × cnt, set before it is registered with the event loop. | blackhole test (`iptables DROP`) while idle, mid-send and with a zero window: the slot is freed within the bound |
| D5 | A connection whose output buffer has not drained for `write_deadline` is closed, and its unacked deliveries are requeued. | test with a client that never reads: memory stays constant and the connection is closed after the deadline |
| D6 | An unsettled delivery older than `consumer_timeout` (set globally and per queue) is requeued, and its delivery count goes up. 0-9-1 cancels the consumer (or closes the channel if the client lacks cancel notifications); 1.0 releases the delivery. | test with a fake clock |
| D7 | Every database session sets `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout` and, on PostgreSQL 17+, `transaction_timeout` when it connects. Every database request also has an application deadline that does not depend on TCP. | integration test reads the settings back; fault test with a stalled database |
| D8 | Every DDL statement the broker issues (migrations, partition maintenance) runs with a short `lock_timeout` and is retried with backoff. Maintenance that cannot get its lock is skipped and tried again later; it never blocks traffic. | test where another session holds a conflicting lock: publish/deliver p99 stays within budget |
| D9 | No recursion in the broker. Every loop either has a bound from a configured limit or is an event loop marked as such. Graph walks (exchange-to-exchange routing, dead-letter chains, policy matching) use fixed-size visited sets and a configured maximum depth. | Clippy/lint check for recursion; review rule; tests with cyclic and maximum-depth topologies |
| D10 | Every retry (database reconnect, statement retry, maintenance) has a maximum attempt count or retry budget, capped exponential backoff and jitter. Retries happen in exactly one layer. | fault-injection test: the database fails 100% of calls for 60 s, then recovers |
| D11 | Every publisher that is blocked for backpressure (ADR 0007) has a deadline. When it expires, the connection is closed with `resource-error` / `amqp:resource-limit-exceeded`. The publisher never waits forever. | test with a consumer that never drains |
| D12 | Graceful shutdown has an overall deadline. After it passes, the process exits through the same path as a crash ([ADR 0008](0008-contain-failures-crash-only.md)). | test: SIGTERM with a stalled database exits within the deadline |

### Configuration

Each deadline above is a configured value with a default. Startup checks
that the values are consistent with each other (for example
`TCP_USER_TIMEOUT` ≥ heartbeat interval, and shutdown deadline > database
statement timeout). It refuses to start if they are not.

### Timer implementation

- Timers live in a preallocated timer wheel with a fixed number of entries
  per connection slot (ADR 0002). Insert and cancel are O(1).
- Time comes from the monotonic clock only ([ADR 0011](0011-time-and-counters.md)).
- After a stall, overdue timers are processed in bounded batches, so a long
  pause does not turn into one unbounded burst of work.

## Consequences

- No client, peer or database fault can hold a connection slot, delivery
  slot or database connection forever. Every resource comes back within a
  known time.
- Operators get more settings to understand. The defaults must be safe, and
  the startup consistency check must explain what is wrong.
- Some legitimate slow clients will be disconnected, for example a
  long-running consumer that exceeds `consumer_timeout`. This matches
  RabbitMQ, and the timeout can be set per queue.
- Recursion is ruled out, so parsers and routing are written iteratively
  with explicit stacks of fixed depth.

## Open questions

- Default values. RabbitMQ's (handshake 10 s, heartbeat 60 s,
  consumer timeout 30 min) are the starting point.
- How to enforce "no recursion" mechanically. Clippy has no direct lint, so
  it may need a custom check in CI.
