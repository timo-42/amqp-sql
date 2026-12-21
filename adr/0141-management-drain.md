# ADR 0141 – Drain management response links

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Apply [AMQP link flow control](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#doc-flow-control)
to [paired management links](0051-amqp10-management.md). The response
sender has one possible source of data, the committed reply retained by
its request partner. Check that partner by slot in the bounded link table
when the receiver requests drain. An idle sender advances its delivery
count by the unused credit and sends a zero-credit Flow immediately,
including when the session window is closed. This Flow also satisfies
an echo request. A later request needs fresh response credit.

If a reply is waiting and has credit, send it before returning unused
credit. Keep a drain pending across [continuation frames](0140-management-fragments.md)
and window stalls. A subsequent receiver Flow may cancel the drain.
After the last fragment, report the drained sender before restoring
request credit. Preserve the existing reply deadline and message slot.
Draining consumes no session transfer numbers or delivery IDs.

Use the same serial arithmetic and Flow encoding for queues and management.
If the output cannot hold the drain Flow, restore the previous count and
credit so the caller can retry. No new runtime allocation is needed.

## Verification

Model successive grants across delivery count wrap, echo and short
output. Vary cancellation before and during a fragmented reply.
Check a full request cycle with PostgreSQL, including an idle
drain, a committed reply with no credit, a single-frame window, a
continuation and a new grant. Include idle and fragmented drain inputs
in the transport corpus and measure consecutive drains with Callgrind.
