# ADR 0068 – Message slots and Basic content header limits

- **Status** Proposed
- **Date** 2026-12-20
- **Extends** [ADR 0002](0002-static-memory-allocation.md)
- **Amends** the Basic delivery header budget in [ADR 0034](0034-delivery-limits.md)

## Message size

Expose the existing message slot width and count to the CLI. Accept
1–16,777,216 bytes per slot and 1–1,024 slots. Validate the product in
64-bit arithmetic before allocation. The CLI caps the arena at the
existing default of 1 GiB. Keep the 1 MiB default width. A slot holds the
body and properties together. A wider slot also increases the working
space required by each PostgreSQL connection. The arena limit covers
only the shared message slots.

Use 64 slots of 16 MiB each in the upstream suite launcher so a single
large publish in [Pika 1.5.2](https://github.com/pika/pika/blob/1.5.2/tests/acceptance/async_adapter_tests.py)
fits. This reduces the number of simultaneous content sequences in that
configuration. The default CLI settings and the per-slot rejection path
remain covered separately.

## Delivery to a smaller AMQP 0-9-1 receiver

A Basic content header cannot be split. For outgoing Basic deliveries
follow the behavior exercised by [Pika's frame limit case](https://github.com/pika/pika/blob/1.5.2/tests/acceptance/inbound_size_limit_test.py).
Permit a single header up to the broker's configured frame buffer even
when a consumer negotiated a smaller frame size. This compatibility
exception may affect peers that reject oversized headers. Body frames
still fit the negotiated value including their eight bytes of framing.
Keep enforcing the negotiated size on incoming frames.

Check the header budget in PostgreSQL before a claim commits, including
the 56-byte reserve for delivery counters. Use the same buffer capacity
when encoding the header in the connection's preallocated frame buffer.
Neither the AMQP 1.0 transfer limit nor its conversion rules change.

## Verification

A raw client negotiates 4,096 bytes and checks the complete wire bytes
of a 50 KB header and fragmented body for both Basic.Get and push.
A restart test retrieves a near-16 MiB confirmed message byte for byte.
CLI tests cover zero, oversized values and the pool boundary. The Pika
suite also checks that an unknown exchange type yields channel error
406. Passive declarations still look up the exchange by name.
