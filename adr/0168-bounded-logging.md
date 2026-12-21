# ADR 0168 – Bounded process logging

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement [ADR 0013 L15](0013-operations-and-linux-runtime.md) on the
existing CLI stderr stream. Keep stdout available for machine-readable
CLI results. The standalone process has a single logging worker, created
after [Landlock](0167-process-restrictions.md) and before the allocator
guard is armed. Its startup handshake has a three-second deadline and
does not wait for a successful write. The initial announcement, pool
report and Landlock status share a 2048-byte startup buffer. Report
readiness independently through [systemd](0165-service-watchdog.md).

For blocking pipes reopen the write end through procfs with O_NONBLOCK
before installing Landlock. Replace only the CLI's copy of descriptor
two. Changing file status flags on the inherited open file description
would affect other writers. If reopening fails, count the records as lost.
For sockets use MSG_DONTWAIT and MSG_NOSIGNAL on every send. Try each
line once. Count short writes, EAGAIN, broken pipes and other errors.
Regular files and terminals can still block the log worker in a syscall.
The AMQP loop never joins a blocked writer. At exit the CLI allows up
to fifty two-millisecond sleeps for a final flush. Pending output can
be lost on exit. The writer has no client or database duties and does
not gate the watchdog.

## Runtime records

The process owns a static sixteen-entry FIFO of enum values. The queue
and fixed startup and worker stacks fall under the process allowance
in [ADR 0164](0164-cgroup-memory.md). Both sides try the queue lock
without waiting. The reader releases the lock before writing and handles
at most sixteen entries per 20 ms poll. Never overwrite an unread record.
Count full-queue and producer lock failures along with write losses in
`amqp_sql_logs_dropped_total`.

Sample cumulative authentication, refusal and database error counters
and publisher pressure at most once per second of monotonic time. Emit
at most one fixed notice per category per sample across all peers.
A pressure episode shorter than the sampling interval can be missed.
Use metrics for counts. Emit a single drain notice on the first stop.
Runtime records contain no peer-controlled bytes, credentials or message
data. The embedded entry points retain caller ownership of descriptors
and workers and only write an initial announcement.

## Verification

Compare FIFO sequences against a deque, fuzz wraparound and overflow,
and measure both ordinary and saturated operation. Exercise a pipe
filled before exec, a resumed reader, a broken pipe and a full Unix
stream socket. Check that failed service notification still produces
a normal failure exit, and that blocked logs do not interfere with
readiness notification, AMQP, health checks, the allocator guard or
shutdown. Verify that every worker inherited the CLI privilege policy.
