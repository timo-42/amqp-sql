# ADR 0164 – Listener memory and cgroup v2 admission

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Apply the startup memory check in [ADR 0013](0013-operations-and-linux-runtime.md)
before binding or allocating pools. Add 32 MiB for process overhead and
272 KiB per local socket to the checked [pool total](0162-pool-accounting.md).
Count the configured AMQP clients, PostgreSQL sessions when enabled and
16 HTTP clients when enabled. Each listener adds its backlog (128 AMQP,
16 HTTP), one extra pending connection, the listener and one transient accept.

Request 64 KiB per direction before listening or connecting, including
database reconnects. Repeat on accepted sockets. Allow for Linux doubling
both values and budget another 16 KiB for socket metadata. The CLI disables
transparent huge pages before starting the listener and fails if that
operation fails. Library callers control their own process policy.

Read at most 8192 bytes of membership data from `/proc/self/cgroup` and
32 bytes per limit, with an extra byte to detect overflow. Validate the
unified path before walking from the current group to the visible root
at `/sys/fs/cgroup` or `/sys/fs/cgroup/unified`. Check the tightest finite
`memory.max`, including ancestors above groups without a delegated memory
controller. Reject an estimate above this limit. Malformed records,
inaccessible files and an unresolved unified hierarchy fail startup.
Legacy-only hierarchies have no v2 check.

## Consequences

The check compares one listener's plan with visible hard limits at startup.
It cannot reserve memory, account for other processes, detect hidden
ancestors or predict future changes. Leave headroom for actual allocator,
stack and kernel costs, including peer-side Unix socket buffering.
Fixed socket buffers can limit throughput on high-latency paths.

Generated tests exercise the estimate and record parsers. The delegated
cgroup test in `conformance/cgroup_memory.py` checks rejection before bind,
a child without a controller, competing limits, successful startup at the
next page boundary and the CLI huge-page setting.
