# ADR 0013: Operate safely on Linux: startup checks, shutdown, health, logs, hardening

- **Status:** Proposed
- **Date:** 2026-12-18
- **Builds on:** [ADR 0005](0005-rust-on-linux.md) (Linux only, own `epoll`
  event loop) and [ADR 0002](0002-static-memory-allocation.md) (startup
  sizing)

## Context

Much of a long-running daemon's instability comes from how it interacts with
the operating system, the supervisor and the people running it, not from its
own logic.

**Sockets and the event loop**

- Closing a file descriptor does not always remove it from epoll, so events
  can arrive for a closed descriptor
  ([Majkowski](https://idea.popcount.org/2017-03-20-epoll-is-fundamentally-broken-22),
  [epoll(7)](https://man7.org/linux/man-pages/man7/epoll.7.html)).
- Writing to a closed socket raises `SIGPIPE`, which kills the process by
  default ([send(2)](https://man7.org/linux/man-pages/man2/send.2.html)).
- When `accept` fails with `EMFILE`, the pending connection stays queued.
  A level-triggered loop then spins at 100% CPU. Warp, libmicrohttpd and
  Qpid all hit this
  ([LKML](https://lkml.iu.edu/hypermail/linux/kernel/0811.0/00291.html),
  [Qpid](https://issues.apache.org/jira/browse/DISPATCH-571)).
- systemd keeps the soft `RLIMIT_NOFILE` at 1024
  ([Poettering](https://0pointer.net/blog/file-descriptor-limits.html)).

**Process lifecycle**

- PID 1 in a container drops `SIGTERM` unless it installs a handler, so
  `docker stop` falls back to `SIGKILL` after 10 s
  ([tini](https://github.com/krallin/tini/)).
- In Kubernetes, `SIGTERM` and removal from endpoints happen in parallel, so
  new connections still arrive after `SIGTERM`
  ([Kubernetes](https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/)).
- Liveness probes that check a shared dependency restart every replica
  whenever that dependency blips
  ([srcco.de](https://srcco.de/posts/kubernetes-liveness-probes-are-dangerous.html),
  [AWS health checks](https://builder.aws.com/content/3Ev53O39izHCtWLzp4XU6t8PC1O/implementing-health-checks)).
- A watchdog fed by a dedicated timer thread keeps reporting "alive" while
  the worker threads are deadlocked
  ([sd_notify](https://www.freedesktop.org/software/systemd/man/latest/sd_notify.html)).
- When a process with a `SO_REUSEPORT` listener exits, connections still
  waiting in its accept queue are reset
  ([LWN](https://lwn.net/Articles/853637/)).

**Memory accounting**

- cgroup v2 counts page cache, kernel memory and socket buffers against the
  memory limit, not just the heap
  ([cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)).
- `mlockall(MCL_FUTURE)` can make later stack growth fail with `SIGSEGV`
  ([mlock(2)](https://man7.org/linux/man-pages/man2/mlock.2.html)).
- Transparent huge pages can stall allocations in compaction
  ([THP](https://docs.kernel.org/admin-guide/mm/transhuge.html)).

**Logging**

- A blocked stdout or stderr pipe (Docker's default blocking log mode, a
  stalled journald) blocks the application writing to it
  ([Docker](https://docs.docker.com/engine/logging/configure/)).

**TLS**

- Expired certificates have caused long outages: Ericsson/O2 in 2018 and
  Microsoft Teams in 2020
  ([example](https://www.thesslstore.com/blog/expired-certificate-ericsson-o2/)).
- TLS handshakes cost the server several times the client's CPU
  ([rustls](https://docs.rs/rustls/latest/rustls/manual/_02_tls_vulnerabilities/index.html)).

**io_uring**

- io_uring was the most exploited Linux attack surface in Google's kCTF.
  Google disabled it on production servers, and Docker's default seccomp
  profile blocks it
  ([Google](https://security.googleblog.com/2023/06/learnings-from-kctf-vrps-42-linux.html),
  [moby](https://github.com/moby/moby/issues/47532)).

**Upgrades**

- Several broker instances share one database, so during a rolling upgrade
  two versions run against the same schema at the same time.

## Decision

**The broker checks its environment before serving and refuses to start
when that environment is unsafe. Its event loop is defensive against every
Linux socket pitfall listed above. It shuts down by draining. It reports
liveness based only on its own progress, logs without ever blocking, and
runs with the least privilege it needs. Two consecutive versions can run
against the same database.**

### Invariants: startup

| ID | Invariant | Verified by |
|---|---|---|
| L1 | **Resources are checked before serving.** Startup computes the file descriptors it needs (connection slots + database connections + listeners + a reserve), raises the soft `RLIMIT_NOFILE` to that number, and refuses to start if the hard limit is lower. It also computes its memory need (pools + worst-case socket buffers with explicit `SO_RCVBUF`/`SO_SNDBUF` caps + an allowance) and refuses to start if that exceeds the cgroup's `memory.max`. | integration tests with a low `ulimit -n` and a low cgroup limit |
| L2 | **Memory is pre-faulted, not locked for the future.** Pools are written to at startup. If locking is configured, it is `mlockall(MCL_CURRENT)` only, after all pools and thread stacks exist. Transparent huge pages are either disabled for the process (`PR_SET_THP_DISABLE`) or requested explicitly for the pools. Under load, minor page faults stay flat. | test reads `/proc/self/stat` before and after load |
| L3 | **Signals are set up before anything else.** Before any thread is spawned, `SIGPIPE` is ignored and `SIGTERM`/`SIGINT`/`SIGHUP` are blocked and delivered through `signalfd`, so every thread inherits the mask. This happens before the listener opens, so the process behaves correctly as PID 1. | container test: `docker stop` exits cleanly with code 0 well before the grace period |
| L4 | **Readiness is announced only when ready.** With systemd `Type=notify`, `READY=1` is sent after the listener is bound, the database pool is connected and topology is loaded. | unit test of the startup order |

### Invariants: event loop and sockets

| ID | Invariant | Verified by |
|---|---|---|
| L5 | **epoll registrations follow the slot.** Teardown of a connection slot calls `EPOLL_CTL_DEL` before `close()`. Registered sockets are never `dup`ed or inherited across `fork`. Event data is (slot index, generation), and events whose generation does not match the slot are dropped. Each connection belongs to exactly one thread's epoll. | test: close a slot, reuse the fd number for a new connection, inject a stale event, and check it is ignored |
| L6 | **Writes never signal and tolerate short writes.** Every socket write uses `MSG_NOSIGNAL`. Short writes keep an offset into the output buffer. `EINTR` is retried and `EAGAIN` waits for writability. | syscall fault injection (ADR 0012 V5) |
| L7 | **`accept` never spins and never stops the listener.** Sockets are accepted with `SOCK_NONBLOCK \| SOCK_CLOEXEC`. A full slot pool means accept, then close at once (ADR 0007 O5), well before the kernel returns `EMFILE`. If `EMFILE`/`ENFILE` happens anyway, the listener is paused on a timer (or a reserved descriptor is used to accept and close). No `accept` error closes the listener or ends the process. | test: exceed the fd limit; CPU stays low and existing connections keep working |
| L8 | **Every connection has `TCP_NODELAY`** and the broker batches its own writes (at most one `writev` per connection per loop turn). | integration test reads socket options |
| L9 | **Closes are graceful when possible and abortive when not.** A normal close sends the protocol close, then `shutdown(SHUT_WR)`, then drains reads under a deadline, then closes. A hostile or timed-out peer is closed abortively (linger 0), so its slot is freed at once. | test: the peer receives the close frame even with unread inbound data pending |
| L10 | **epoll is the baseline.** io_uring, if added, is opt-in. When `io_uring_setup` fails with `EPERM`/`ENOSYS`, the broker falls back to epoll. CI runs the conformance suites with io_uring blocked. | CI matrix |

### Invariants: shutdown and upgrades

| ID | Invariant | Verified by |
|---|---|---|
| L11 | **Shutdown drains.** On `SIGTERM` the broker: (1) keeps accepting for a configurable delay (to cover endpoint removal), (2) stops accepting without closing the listening socket and drains the accept queue, (3) sends connection-forced closes (0-9-1 `connection.close` 320, 1.0 `close` with `amqp:connection:forced`), (4) stops new deliveries and waits for in-flight commits up to the shutdown deadline (ADR 0006 D12), (5) releases its leases, then exits. Anything not committed is not acknowledged (ADR 0003). | rolling-restart test under load: no lost confirmed messages, no TCP resets from the accept queue |
| L12 | **Two versions run together.** Version N and N−1 can run against the same database at the same time. Schema migrations are expand-then-contract over at least two releases, and every migration runs under `lock_timeout` (ADR 0006 D8). Rows written by a newer version are handled as described in ADR 0009 I8. | CI test with mixed versions sharing one database |

### Invariants: health, logs and metrics

| ID | Invariant | Verified by |
|---|---|---|
| L13 | **Liveness means progress.** Each event-loop thread increments a progress counter every turn. The systemd watchdog (`WATCHDOG=1`) is fed only after every thread's counter has moved since the previous ping, never by a timer alone. Liveness never depends on PostgreSQL. | test: stall one worker thread; the watchdog stops being fed |
| L14 | **Readiness may depend on the database, health must not cascade.** Readiness reports database reachability and pool headroom, but a database outage must not cause every instance to be killed. Liveness (L13) stays good while the database is down, and the broker keeps serving with backpressure (ADR 0007). | test: stop PostgreSQL; the broker is not killed, and recovers when PostgreSQL returns |
| L15 | **Logging never blocks serving threads.** Event-loop threads write fixed-size records into a preallocated ring (ADR 0002). When it is full, records are dropped and counted. A dedicated thread writes the ring to a non-blocking stdout or journald socket and ignores `EPIPE`. Repeated messages from the same call site and peer are rate-limited. | test: `SIGSTOP` the log reader and fill its pipe; AMQP traffic is unaffected and `logs_dropped` rises |
| L16 | **Metrics are bounded.** Metrics are fixed arrays of counters and histograms allocated at startup. Per-queue and per-connection metrics have a hard cardinality cap. Health and metrics are served on a separate listener with its own capacity ([ADR 0014](0014-observability-metrics-endpoint-no-traces.md)). | test: more queues than the cap; memory constant and overflow counted |
| L17 | **The running version is reported**, so stale instances can be found: in metrics, in the startup log, and in the `version` server property (0-9-1) / `version` connection property (1.0). | integration test |

### Invariants: TLS and privileges

| ID | Invariant | Verified by |
|---|---|---|
| L18 | **Certificates reload without restart.** On `SIGHUP` (or a file change), a new certificate and key are parsed into a preallocated staging slot and validated (key matches certificate, not expired), then swapped in atomically. Existing connections are unaffected. An invalid reload keeps the old certificate and logs why. Days until expiry is a metric, with a warning below 14 days. | test: reload valid, mismatched and expired certificates |
| L19 | **Handshakes are bounded.** Concurrent TLS handshakes are capped globally and per source address, and each has an absolute deadline (ADR 0006 D2). TLS session ticket keys are random, held only in memory and rotated (or tickets are disabled). | handshake-flood test: established connections' p99 holds |
| L20 | **Least privilege after startup.** Once listeners are bound and certificates and configuration are read, the process runs as a non-root user with no capabilities and `no_new_privs` set. Where the kernel supports it, a Landlock ruleset limits it to reading the certificate directory and to connecting only to the configured database. The shipped systemd unit enables `NoNewPrivileges`, `ProtectSystem=strict`, `PrivateTmp` and a `SystemCallFilter`. | test: after startup, opening `/etc/shadow` and calling `execve` both fail with `EACCES`/`EPERM` and the broker stays healthy |
| L21 | **The OOM killer is not disabled.** The broker never sets `oom_score_adj = -1000`, which would make the kernel kill PostgreSQL instead. Static sizing (L1) is the protection. | review rule |

## Consequences

- Misconfigured hosts are caught at startup with a clear message instead of
  failing under load weeks later.
- The broker behaves correctly under systemd, Docker and Kubernetes without
  wrapper scripts or init shims.
- Rolling upgrades need schema discipline (expand and contract), which slows
  down some schema changes.
- Hardening such as Landlock and seccomp can break things the broker
  legitimately needs (certificate reload, DNS resolution on reconnect). Each
  rule needs a test of the broker's own operations, not only of the denied
  ones.

## Open questions

- ~~How readiness and metrics are exposed~~: resolved by
  [ADR 0014](0014-observability-metrics-endpoint-no-traces.md) (read-only
  `/metrics` and `/health/*` listener on a separate port).
- Whether to support handing the listening socket to a new process for
  zero-downtime upgrades of a single instance, or rely on several instances
  behind a load balancer.
