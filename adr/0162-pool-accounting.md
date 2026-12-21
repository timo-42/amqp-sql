# ADR 0162 – Listener pool accounting

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Compute the requested backing array sizes before binding. Use checked
multiplication and Rust array layouts for the target build. Reject an
unrepresentable pool or sum. Count connection and message slab slots,
frames, connection buffer descriptors, Basic channels, AMQP 1.0 sessions
and links, shared channel states, subscription slots, ordering handles,
delivery credits and source admission buckets. Charge the larger of the
two protocol widths for shared states.

Include PostgreSQL slots, routing and transport buffers and the message
arena only with database service. Include the password worker's fixed
Argon2 blocks only with password accounts. Certificate-only listeners
omit them. Include metrics client slots only with the HTTP listener.

Provide the calculation to library callers through `memory_plan`. With
`serve --memory-plan`, print the JSON breakdown on stdout without binding,
reading PostgreSQL settings or reserving any pools. Check the existing
[message](0068-message-size-and-header-limits.md) and
[frame](0161-frame-capacity.md) caps first. An optional positive
`--max-pool-bytes` also bounds the aggregate for planning and serving.
Reject a smaller allowance before creating listeners. Preserve the first
startup line for supervisors. Log the same JSON on the following line
before activating the allocation guard.

Debit the calculated total using the actual element type at reservation
and verify the remaining budget reaches zero. Use fallible reservations
and write the large byte arenas in bulk at startup. This brings forward
the cost of touching pages previously left to the first users of each
message slot. A successful reservation cannot guarantee physical memory
under Linux overcommit.

The total excludes allocator bookkeeping, worker stacks, thread setup,
executable mappings, socket buffers and other kernel charges. It is a
pool limit. The broader process and cgroup requirements in
[ADR 0013](0013-operations-and-linux-runtime.md) still apply.

## Verification

Compare randomized limits to decoded totals and check actual array
reservations across both protocol widths and the admission bucket floor.
Test overflow, dry runs with an occupied port and no database environment,
the exact CLI cap, one byte below, a constrained address space, account
and certificate modes, both metrics settings and PostgreSQL startup.
Fuzz sizing independently of allocation. Benchmark transport-only,
PostgreSQL and overflowing configurations.
