# ADR 0092 – Queue argument equivalence and scalar lists

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Amend [queue metadata](0055-queue-metadata.md). Queue.Declare
checks the semantic equivalence of queue options. Application fields
and the single-member leader locator do not affect queue operation.
Validate them on every declaration. Preserve the metadata supplied at
creation across otherwise equivalent Basic redeclarations. AMQP 1.0
management PUT still compares the complete metadata and returns 409
on conflicts. Queue type, ownership, durability, expiry, limits and
other operational options retain their checks.

Schema 50 adds a Basic declaration flag to the queue function. Its
default preserves strict comparison by storage callers. The vhost lock,
queue creation, ownership check and metadata write stay in one transaction.

Accept flat Basic field arrays of supported scalars as application
values. Encode them as AMQP 1.0 lists for management GET and accept
list0, list8 and list32 on queue PUT. Preserve element order, types
and nulls. Reject nested containers and validate stored values on read.
The 16-field and 256-byte metadata limits include the arrays. Stop
older listeners before migrating because they cannot read list metadata.

## Verification

Generate lists with null and integer values. Round-trip stored arrays
through management maps and queue PUT. Exercise invalid lengths, malformed
scalars, reserved options, duplicate keys and nesting. Check creation,
redeclaration, operational mismatches and persistence across restart.
Run the Java QueueLifecycle tests and the declaration and management
fuzz targets and instruction benchmarks.
