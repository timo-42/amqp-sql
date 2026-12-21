# ADR 0161 – Listener frame capacity

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Expose the existing `Limits::frame_max` through `serve --frame-max BYTES`.
Keep the default of 131072 bytes. Allow 4096 through 1048576 inclusive.
Multiply by the connection slot count in 64 bits before binding. Limit
this CLI pool to its default allocation of 128 MiB. The same frame
buffer serves as input and as scratch space for large outgoing frames.
Small reply buffers and [message slots](0068-message-size-and-header-limits.md)
have their own budgets.

AMQP 0-9-1 offers the configured maximum in Tune. AMQP 1.0 advertises
the listener's receive capacity in Open independently of the peer's
offer. A publisher that accepts only 512-byte replies can still send a
full-size frame. A receiver may need many fragments for the same
message. A smaller peer limit must not prevent a large inbound Attach
with unsettled state. Preserve the 512-byte limit before Open and
[reject oversized prefixes](0098-corrupt-frame-prefix.md) without
reading their bodies.

## Interoperability

Broker-J's nonterminal Transfer test sizes a string from the receiver's
Open reply and publishes it in one frame on a second connection.
The encoding and frame header exceed that connection's receive budget.
Mirroring the peer offer on the receiver let the publisher proceed but
prevented valid asymmetric reattachment. The test also expected a second
Transfer after spending its only frame of session credit. Retain the
[Flow request](0123-fragment-window-update.md) and wait for credit.

## Verification

Exercise invalid options and the exact pool boundary. Check Tune, Open,
prefix enforcement and both protocols' body fragmentation at multiple
capacities. Generate peer offers above and below the configured maximum.
Include a minimum-offer Open in transport fuzzing and benchmarking.
