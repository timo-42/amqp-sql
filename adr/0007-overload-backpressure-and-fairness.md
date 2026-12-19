# ADR 0007: Overload degrades into backpressure, fairly and cheaply

- **Status:** Proposed
- **Date:** 2026-12-18
- **Extends:** [ADR 0002](0002-static-memory-allocation.md), which defines what
  happens when a pool runs out. This ADR covers fairness, cost and recovery.

## Context

Once memory is static (ADR 0002), overload no longer crashes the broker. It
can still make the broker useless: everything slows down, one tenant starves
the others, or the system gets stuck in a degraded state after the cause is
gone.

- **Global blocking hurts innocent clients.** RabbitMQ's memory and disk
  alarms block publishers on the whole cluster
  ([alarms](https://www.rabbitmq.com/docs/alarms)). It stops reading the
  socket of a blocked 0-9-1 connection, which also stops that connection's
  acks from being processed. Freeing memory needs those acks, so the
  connection can deadlock
  ([AMQP flow control](https://www.rabbitmq.com/blog/2024/09/02/amqp-flow-control)).
  ActiveMQ 4.x had the same deadlock with TCP-level flow control
  ([ActiveMQ](https://activemq.apache.org/components/classic/documentation/producer-flow-control)).
- **One connection can starve an event loop.** In an event loop, one slow or
  very busy piece of work delays every other request on the same loop
  ([Cloudflare](https://blog.cloudflare.com/the-problem-with-event-loops/)).
  The epoll man page warns that draining one busy file descriptor can starve
  the others ([epoll(7)](https://man7.org/linux/man-pages/man7/epoll.7.html)).
- **Metastable failures.** A trigger pushes a system into overload, and
  retries or other feedback loops keep it there after the trigger is gone.
  Retry policy sustained more than half of 22 studied incidents, which
  lasted 1.5–73.5 h
  ([Bronson et al.](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf),
  [Huang et al., OSDI 2022](https://www.usenix.org/conference/osdi22/presentation/huang-lexiang)).
- **Fallback paths fail when they are needed.** Code that only runs during
  failures is rarely exercised and makes outages worse
  ([AWS](https://builder.aws.com/content/3EuS9Sakq7L3VLQIF3qzfMfke1Y/avoiding-fallback-in-distributed-systems)).
- **Rejecting work must be cheaper than doing it.** Otherwise load shedding
  becomes the overload
  ([AWS load shedding](https://builder.aws.com/content/3Eun1EEyX6p2e3VYNyRLSJzLuMV/using-load-shedding-to-avoid-overload),
  [Google SRE](https://sre.google/sre-book/handling-overload/)).
- **Connection storms.** After a restart, every client reconnects at once.
  RabbitMQ recommends a listen backlog of 4096 for this
  ([networking](https://www.rabbitmq.com/docs/networking)). Kafka limits the
  rate at which it accepts connections, and delays accepts rather than
  refusing them, because refused clients "immediately reconnect"
  ([KIP-612](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/152115302/KIP-612+Ability+to+Limit+Connection+Creation+Rate+on+Brokers)).
- **Queue depth is the wrong alarm.** AWS alarms on message age, not depth
  ([AWS backlogs](https://builder.aws.com/content/3EuRcgkTP1MI0c7zM8W6HL3WIqA/avoiding-insurmountable-queue-backlogs)).

## Decision

**When demand exceeds capacity, the broker slows down the clients causing
it, keeps everyone else working, sheds excess work at the cheapest possible
point, and returns to full throughput on its own once the cause is gone.**

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| O1 | **Acks keep flowing.** When a 0-9-1 connection is blocked for publishing, the broker still reads and processes `basic.ack`/`nack`/`reject`, `basic.cancel`, `channel.close`, `connection.close` and heartbeats. It holds back content frames instead of stopping the socket reader. In 1.0, the broker withholds credit only on the links whose target is short of resources; other links on the same session keep flowing. | test: one connection publishes into a full pool and acks deliveries on the same connection, and does not deadlock. 1.0 test: link A targets a full queue, link B an empty one, and B's throughput is unaffected |
| O2 | **Backpressure is local first.** A full queue, a vhost over its limit, or a slow publisher blocks only the publishers involved. Broker-wide blocking (`connection.blocked`) is used only when a shared pool (message buffers, database commit capacity) is past its high watermark, and it clears below a lower watermark. | tests for each limit; flap test around the watermark |
| O3 | **Fair event loop.** Each loop turn handles at most a configured budget of bytes, frames and deliveries per connection. A connection with work left over goes to the back of the ready list. TLS handshakes and processing of database results are split into budgeted chunks the same way. | test: one client floods at line rate while another sends heartbeats; the second client's p99 stays below the bound; loop-iteration time histogram |
| O4 | **Fair database access.** Group commit fills each batch fairly across vhosts and connections, and each vhost has a configured share of message buffers and commit capacity. One tenant cannot use up the whole pool. | test: tenant A floods at full rate while tenant B publishes at 1%; B's confirm latency stays within 2× its baseline |
| O5 | **Shedding is O(1).** Refusing a connection (slot pool full, handshake rate exceeded, per-IP limit) costs O(1) work and never touches the database. Connections that have not yet authenticated come from a separate, smaller pool, so they cannot starve authenticated ones. | test: 50k simultaneous connects; existing connections keep their p99; CPU spent on rejection is bounded |
| O6 | **Connection storms are smoothed.** Completing handshakes is rate-limited globally and per source address, by delaying accepts rather than refusing them. The listen backlog is configured and checked at startup against `net.core.somaxconn`. | reconnect-storm test: every client eventually connects and established clients are unaffected |
| O7 | **Exhaustion has exactly one outcome per case.** Every "pool full" or "limit reached" path ends in one documented behaviour: block (with the deadline from ADR 0006 D11), reject with a protocol error, or apply the queue's `x-overflow` policy. Nothing is silently dropped, and nothing waits without a deadline. | a test per pool or limit, listed in a table in the code |
| O8 | **No failure-only code paths.** Recovery mechanisms run all the time in normal operation, not only during failures. Examples: lease renewal and takeover between instances, NOTIFY loss covered by regular polling ([ADR 0010](0010-postgresql-usage-invariants.md)), reconnection with a full re-sync. | simulation: the same code paths show up in coverage of fault-free runs |
| O9 | **Recovery without humans.** After a database outage or an overload ends, goodput (confirmed publishes and acked deliveries per second) returns to its normal level within a bounded time, with no restart. During the outage, database load from retries stays within the retry budget (ADR 0006 D10). | fault test: database unavailable for 60 s under full load; measure recovery time and retry rate |
| O10 | **Overload is visible.** Rejected connections, blocked publishers, withheld credit, shed requests and retries all have counters. Rejected work is kept out of latency metrics. The age of the oldest ready message and of the oldest unacked delivery per queue are exported. | metrics present in integration tests |
| O11 | **Polling is cheap.** `basic.get` on an empty queue is answered from in-memory state without a database round trip and costs no more than a normal frame. It is also subject to a per-connection rate budget. | test: a tight `basic.get` loop does not raise other tenants' p99 |
| O12 | **Restarts do not stampede.** The work an instance does when it starts (loading topology, reclaiming leases, catching up on queues) is throttled so it cannot starve live traffic on other instances. | test: restart one of two instances under load; the other's p99 holds |

### Watermarks

Each shared pool has a high and a low watermark (hysteresis). Crossing the
high watermark starts backpressure and dropping below the low one releases
it. This stops the broker from flapping between blocked and unblocked on
every message.

## Consequences

- Under overload, well-behaved clients and tenants keep the latency they
  had; the clients causing the load are throttled or refused.
- 0-9-1 needs a more careful frame reader than RabbitMQ's "stop reading the
  socket": it must decode and act on non-content frames while content frames
  are held back. The per-connection read buffer must be big enough for one
  frame plus the control frames that may follow it.
- Per-vhost shares make the pool split a configuration concern. Shares that
  are too small waste capacity, and shares that are too large weaken
  isolation.
- Every protection here adds a counter and a test. Overload behaviour is
  part of the conformance and soak test suite, not left to chance.

## Open questions

- Whether per-vhost shares are hard partitions or a guaranteed minimum plus
  a shared overflow area.
- Defaults for the per-turn budgets and the handshake rate.
