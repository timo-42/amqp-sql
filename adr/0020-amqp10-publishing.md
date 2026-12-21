# ADR 0020 – AMQP 1.0 queue publishers

- **Status** Proposed
- **Date** 2026-12-20

## Context

Queue publishers on AMQP 1.0 and AMQP 0-9-1 must share delivery order,
queue limits and commit semantics. An address can be deleted and recreated
while a client holds a link to it.

## Decision

Use a startup pool of max_links_per_session links per connection, shared
across sessions. Initially mirror the sender's handle within the negotiated
limits. Keep the link name, encoded target and decoded queue name in fixed
255-byte fields. Decode percent escapes once and reject invalid UTF-8, NUL,
empty names and unescaped slashes in the queue component.

Check the queue before granting one credit. Bind the link to the queue ID.
Every transfer rechecks both ID and name in the append statement. A stale
link receives Released and Detach. On a missing queue send Attach with null
target and Detach without credit. Require the peer's Detach within ten
seconds. End frees the session's links.

The first mapping accepts format zero, empty or absent header and properties,
and one binary Data or binary AMQP Value spanning one or more frames. Store the bytes
with empty Basic properties and the queue name as the routing key. Decline
unsupported sections to avoid losing content. Use receiver settle mode first.
For unsettled transfers send Accepted after commit, Released on definite
rollback, and leave the delivery unsettled if resolution fails. Restore the
session window after each completed transfer, even on a link error. Transfer
and delivery numbers use AMQP serial arithmetic.

## Fragmented deliveries

Follow the [AMQP transfer rules](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-transfer).
Charge session window on each transfer and link credit on the first frame
of a delivery. Reopen a single session slot after each intermediate
frame. Echo requests report zero link credit during assembly. Validate
repeated delivery IDs, tags, format and settlement against the link's
active delivery. Aborted deliveries consume a delivery number, return
credit and require no disposition.

Advertise max_message_size for the entire encoded message. Borrow single
frames directly. Reserve one shared message slot per fragmented delivery
and decode the assembled message only on its final frame. Release the
slot after copying into the database request or on cancellation,
oversize input, Detach, End or connection loss. A 30-second absolute
assembly deadline detaches a stalled link. The existing Detach deadline
then bounds the peer's reply.

## Verification

The transport model checks session mapping, handle reuse, serial wrap,
percent decoding, pre-settled sends, arbitrary frame splits and deadlines. One successful
unsettled transfer costs 62 reply bytes including credit replenishment.
The AMQP 1.0 fuzz corpus and benchmark cover attachment and transfer.
The PostgreSQL suite sends from Proton to Pika, forces a deferred trigger
failure, and tests deletion and recreation behind a live link. Raw transfers
exercise interleaving, abort and oversize handling. The runtime test reuses
a single message slot after connection loss and advances a simulated clock
to the assembly and Detach deadlines.
