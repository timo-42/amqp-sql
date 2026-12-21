# ADR 0083 – Coordinator rejection outcomes

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Remember whether the controller's Source outcomes include
`amqp:rejected:list`. Omission leaves all outcomes available. If the
controller excludes Rejected, send a closing Detach with the transaction
error instead of returning an unsupported disposition. Abort a transaction
owned by the closing coordinator before sending Detach. Other coordinators
retain their reservations. Arm the usual Detach deadline and refresh the
session window when the peer acknowledges the Detach.

## Verification

Vary array widths, outcome order and omission. Test an unknown discharge
with a controller-settled delivery through PostgreSQL and verify release
before Detach and redelivery on the same session. Exercise the failure
in the transport fuzzer, benchmark and upstream Broker-J Discharge tests.
