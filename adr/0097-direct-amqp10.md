# ADR 0097 – Direct AMQP 1.0 on an anonymous test listener

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement the [direct header](0001-amqp-broker-backed-by-sql.md) as a
separate opt-in. The [SASL requirement](0019-amqp10-transport.md) stays
in force unless the operator supplies both `--test-mode` and
`--allow-direct-amqp10` on a loopback listener. The runtime exposes this
combination as `GuestAccess::Direct`. Existing boolean callers of
`serve_configured` keep SASL negotiation. No account or deny listener
accepts a direct Open.

Charge each accepted direct header to the global and per-IP login budgets.
Retain the complete header on deferral under the original handshake
deadline. Reply with the AMQP 1.0 header, assign the loopback guest
principal and enter the ordinary Open phase. Keep the 512 byte pre-open
limit, host authorization, session limits, idle deadlines and handshake
permit until Open succeeds. SASL and AMQP 0-9-1 remain available.

Amend [publisher credit](0088-publisher-credit.md). A successful
nontransactional pre-settled transfer needs no disposition. Apply the
same four-frame or four-delivery refresh rule as unsettled transfers.
When no response is due, rearm reads after the database outcome, preserving
any pending write. Keep immediate Flow for abort, pre-settled failure and
pre-settled transactional completion. This permits a pipelined Close
without an intervening redundant credit update.

## Verification

Run the Broker-J protocol suite with a SASL listener on port 5672 and a
direct-enabled listener on 5673 sharing the same PostgreSQL database.
Advertise anonymous support to the external test harness. Check both
header requests and the pre-settled pipeline. Wire tests cover invalid
configuration, guest vhost isolation, oversized frames, admission pacing,
permit release and committed deliveries across protocols. Property tests
compare Open against SASL and model mixed settlement modes. The AMQP 1.0
corpus and benchmarks include direct Open and pre-settled bursts.
