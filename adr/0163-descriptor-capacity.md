# ADR 0163 – Linux descriptor capacity and startup signals

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement the descriptor check in [ADR 0013](0013-operations-and-linux-runtime.md)
before binding or allocating the listener pools. Count inherited descriptors
through Linux procfs before creating workers. Exclude the directory used for
the count and allow at least three descriptors for standard streams.
The directory scan stops at the process hard limit or the Linux descriptor
number bound. If the current soft limit prevents opening the directory,
allow room for the broker and retry the snapshot once. Fail startup if
the snapshot cannot be obtained.

Add a descriptor for each configured AMQP connection slot, the listener,
epoll and each enabled PostgreSQL session. Include signalfd for process
signal handling. An enabled HTTP worker adds sixteen client sockets,
a listener and epoll. Reserve eight additional descriptors for concurrent
accept-and-close operations, reconnects and transient process needs.
Raise the process soft RLIMIT_NOFILE when necessary. Preserve higher soft
limits and never raise the hard limit. Refuse insufficient capacity and
report the computed requirement in the successful startup announcement.
Embedders must budget for descriptors they open after the initial snapshot.

A service manager can subsequently reduce the limit, and the host can
exhaust its shared file table. On resource errors, remove interest in the
affected listener and re-enable it after 100 ms of monotonic time. The
HTTP worker checks this timer on its existing 50 ms tick and on events.
Continue handling existing connections during backoff. Preserve the AMQP
[admission limits](0041-handshake-admission.md) and never rearm a listener
during the AMQP drain.

## Startup and shutdown

For entry points that handle process signals, block INT, TERM and HUP and
register signalfd before bind. Workers inherit the mask. Restore the
caller's original mask on return, including startup errors. Library entry
points without signal management retain the caller's policy.

Check for a stop before connecting the database, during each bounded
startup handshake and before entering service. No clients have been
accepted at these checkpoints. Exit successfully on a stop without
announcing readiness. After startup, keep the existing
[bounded drain](0040-observability-and-drain.md). Consume HUP without
closing connections. The [TLS proxy](0129-tls-proxy.md) owns certificate
reloads.

## Verification

Test the exact limit, insufficient hard and low soft limits, inherited
descriptors, optional services and large counts. Reduce the limit of a
running broker to three. Check pending accepts, existing AMQP and HTTP
traffic, bounded event-loop turns, recovery and zero post-startup
allocations. Under the same pressure, commit a settlement and a publish,
drain and verify the queue after restart. Check mask restoration, HUP on
an established client and termination while a database peer withholds
its startup reply.
