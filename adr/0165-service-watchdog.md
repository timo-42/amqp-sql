# ADR 0165 – Service notifications and watchdog progress

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement L13 of [ADR 0013](0013-operations-and-linux-runtime.md) on the
existing AMQP event loop. Entry points that own process signals read
`NOTIFY_SOCKET` at startup. Other entry points leave supervision to the
caller. Accept filesystem paths beginning with `/` and Linux abstract
addresses beginning with `@`. Reserve an additional descriptor and use
one bounded nonblocking Unix datagram socket. Its buffers fit within
the fixed process allowance in [ADR 0164](0164-cgroup-memory.md).

Send `READY=1` on entry to the serving loop after startup checks, worker
startup and the initial HTTP snapshot when enabled. Failure to deliver
this notification fails startup. Send `STOPPING=1` on the first stop
request in service. Keep the watchdog active during the bounded drain.

Without `WATCHDOG_USEC`, or when `WATCHDOG_PID` identifies another
process, send only lifecycle notifications. Validate decimal settings
before binding. Require at least 200 ms to accommodate the idle HTTP
poll and require the timeout in nanoseconds to fit in a u64. Allow
additional margin for CPU scheduling and password verification when
choosing the service timeout.

## Progress

Check once per quarter interval on the monotonic clock. Include the
next check in the epoll wait even with HTTP disabled. Advance the next
deadline from the actual check time. A delayed loop cannot send a burst
of missed pings. Send `WATCHDOG=1` only if all enabled counters advanced
since the last attempted ping. The AMQP loop counts turns, the HTTP
worker reports event batches including idle polls and the password
worker reports completed mailbox visits. The latter two have single
writers and saturating atomic counters. At startup each enabled worker
must make progress before the first ping.

Database failures affect [readiness](0040-observability-and-drain.md).
The watchdog continues while workers progress through reconnects.
After startup count failed sends in `amqp_sql_notification_errors_total`.
Keep serving and try the next scheduled notification at the original
address. A supervisor can still time out the broker during a prolonged
notification failure.

## Verification

Compare the scheduler against a model of pending worker activity and
stall each counter independently. Exercise filesystem and abstract
sockets, PID selection, startup errors, descriptor limits, process
suspension, a full receive queue, socket replacement, shutdown and
PostgreSQL session loss. Check the allocation counter and maximum
metrics response size. Fuzz the timing and configuration inputs and
benchmark both advancing and stalled counters.
