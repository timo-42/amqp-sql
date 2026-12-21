# ADR 0051 – AMQP 1.0 management links

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use the paired link convention of the
[RabbitMQ AMQP Go client](https://github.com/rabbitmq/rabbitmq-amqp-go-client/blob/v1.6.0/pkg/rabbitmqamqp/amqp_management.go).
A pair has opposite directions, the same name and session, settled
transfers, receiver settle mode first, the address `/management` and the
boolean Attach property `paired`. Each request has a message ID, operation
in the subject, path in the address and `$me` as reply address. Preserve
the ID's type and bytes in the correlation ID. Bound binary and string IDs
to 255 bytes. Return the three-digit status in the response subject.

Implement PUT, GET and DELETE on `/queues/{name}` and DELETE on
`/queues/{name}/messages`. Decode a percent escape exactly once. Reject
empty names, embedded NUL, direct reply addresses and invalid UTF-8.
Validate the AMQP value map and translate supported arguments using the
same scalar conversion and queue declaration checks as the messaging
paths. Unknown fields and duplicate arguments fail the request.
The compatibility target for this increment is queue management.
Exchange and binding operations still require AMQP 0-9-1.

Use the same vhost, resource permissions, dead-letter permissions,
exclusive ownership, admission checks and PostgreSQL operations as
AMQP 0-9-1. Read the stored declaration, queue flags and counts together
during passive inspection. Reconstruct the optional argument suffixes
from schema 32. Report an empty replica array and leader string because
the broker does not run queue replicas. An explicit false single-active
flag and an omitted flag share a stored representation. Omit the
inactive flag on inspection. Classic is the default type.

## Bounds and failure handling

Reserve one message slot on the first fragment and keep the request
until database completion. The connection serializes database operations.
Check response capacity before a mutation and hold success until the
transaction commits, including after commit resolution. An unresolved
outcome can return a service error. For inspection, the stored arguments
may only become available after the query. Use status 413 for a response
that cannot fit a single transfer within the negotiated limits and the
3800-byte response budget.

Replace the request in its existing slot with the encoded response.
The request link regains one credit after sending that response.
A response waiting for session window or link credit shares the absolute
30-second partial-delivery deadline. Scan the bounded link table for a
writable pair on Flow. A stalled pair cannot block other pairs. Detach
releases held bytes and invalidates the other half's pending work before
a handle can be reused. End and disconnect release all reservations.

## Interoperability

For a fixed terminus requesting configuration durability, offer an
ordinary non-durable terminus. Continue to reject unsettled-state
recovery. Recheck a subscribed link's credit on committed settlement,
so an idle probe does not impose its retry delay on the next delivery.

Keep the stored signed and unsigned 64-bit tags of
[ADR 0022](0022-message-properties.md). On AMQP 0-9-1 delivery,
encode nonnegative signed long-long values in the top-level header table
with the lower-case tag understood by
[amqp091-go](https://github.com/rabbitmq/amqp091-go/blob/v1.17.0/read.go).
This preserves their numeric value with both Go and Pika. Leave negative
values, nested tables and opaque bytes intact. Negative long-long fields
remain a compatibility limitation for clients accepting only lower-case
tags.

## Verification

Run the eight omq scenarios against a private PostgreSQL instance with
loopback listeners for both IP families. Exercise late rollback, access
denial, delayed response credit, independent pairs, fragmented requests,
queue inspection, purge and deletion with raw frames, Proton and Pika.
Property tests cover correlation, stored arguments and long-long values.
The management and amqp10 fuzz targets exercise message and link state.
The transport benchmarks cover queue declaration and inspection.
