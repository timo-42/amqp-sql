# ADR 0166 – AMQP 1.0 broker identity

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Complete L17 of [ADR 0013](0013-operations-and-linux-runtime.md) by
including `product`, `platform` and `version` in the properties field of
the AMQP 1.0 Open. Use symbol keys and UTF-8 string values. Report the
same product (`amqp-sql`), platform (`Rust`) and Cargo package version as
[AMQP 0-9-1](0067-amqp091-compatibility.md). Keep the existing container
ID, directional frame limits, channel limit and idle timeout. Leave the
four locale and capability fields null. Use the same Open for direct
and SASL connections, including an Open sent before an error Close.

Compile the constant fields and their lengths into the binary. Check
at compile time that the complete list fits list8, which also bounds
the embedded map8 and version string. The Open occupies 91 bytes plus
the package version length. This updates the [transport
budget](0019-amqp10-transport.md) to four writes and 147 bytes plus the
version length through Open for the PLAIN-only handshake. The extra
bytes carry the identity and require no additional round trip.

## Verification

Generate frame capacities, session counts and output buffer sizes.
Check encoded properties, lengths and insufficient capacity. Feed
successful Open responses back through the decoder in the transport
fuzzer. Compare Pika and Proton properties against the CLI version,
startup announcement and build metric. Measure the existing negotiation
benchmarks including the minimum peer frame size and maximum Open.
