# ADR 0169 – AMQP 1.0 anonymous relay

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Offer the [OASIS anonymous terminus](https://docs.oasis-open.org/amqp/anonterm/v1.0/anonterm-v1.0.html)
in Open. The symbol array adds 19 bytes to [ADR 0166](0166-open-properties.md).
The PLAIN-only handshake through Open now takes four writes and 166 bytes
plus the version length. A non-durable, non-dynamic Target with a null
address requests a relay. Keep a missing Target and an empty string
distinct. This has no effect on authentication.

For each completed message, reset the node, routing key, subject selection
and identity. Interpret Properties.to using the queue and exchange address
grammar. A plain name selects an existing queue literally. Only an explicit
[plain Attach](0074-plain-queue-addresses.md) may create a queue. This
prevents message addresses from creating durable topology. Fixed links
retain the original Attach destination.

Use normal publisher credit and one pooled message slot through asynchronous
lookup, including single-frame transfers. Check the user ID, write access,
topic keys and copied destinations before lookup. Resolve in the connection's
vhost using publisher database capacity. Pin the returned ID for the
existing append or transaction path. A lookup never yields Accepted.
Release the reservation on failure. No new database objects are required.

Include the originating binary delivery tag in Error.info. Use Rejected
when the source permits it and the posting is unsettled. Otherwise restore
session credit before closing the link with Detach. For pre-settled
transactional failures report rollback through the controller. An unsettled
missing destination rejected before enlistment leaves the rest of the
transaction eligible for commit. This narrows [ADR 0039](0039-local-transactions.md)
for this one case. Authorization failures still force rollback. For
[validated user IDs](0069-validated-user-id.md), an unsettled relay
that supports Rejected receives the same unauthorized-access condition
in the outcome. Fixed publisher links retain their Detach behavior.

## Verification

Run the ten Broker-J AnonymousTerminusTest cases alongside Open and Begin.
Exercise relayed and fixed links with Proton and inspect committed messages
through Basic.Get. Check queue and topic permissions, fragmented transfers,
unknown destinations, transaction boundaries and link reuse. Generate
binary tags and settlement modes. Exercise alternating destinations and
failure in the transport fuzzer and instruction benchmark.
