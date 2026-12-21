# ADR 0105 – Default outcome for unsettled queue deliveries

- **Status** Proposed
- **Date** 2026-12-20

## Decision

An unsettled queue source advertises Modified with delivery-failed true
as its [default outcome](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-source).
The broker validates the receiver's proposed outcome and supplies the
actual default on Attach and reattachment. Include the encoded default
in the peer frame budget. Pre-settled transfers need no default.

A receiver Disposition with omitted or null state leaves the delivery
state unchanged. Without settlement it has no effect on a claim, timer
or credit. With settlement, use the default for outstanding ordinary
deliveries. A prior Received report leaves the outcome undetermined.
Explicit terminal outcomes already go through the ordinary settlement
path. Keep the existing checks for partial transfers, receiver settle
mode second and deliveries enlisted in transactions.

Use the same [failure accounting](0034-delivery-limits.md) as disconnect
and expiry. Only the settlement transaction can return the message or
remove it after the delivery limit is exceeded. A repeated disposition
for a completed delivery is harmless. No new claim state is required.

## Verification

Vary omission, null and explicit outcome across serial ranges wrapping
through zero. Benchmark and fuzz a full window with implicit settlement.
Exercise the advertised default, a progress report, redelivery, duplicate
settlement and exhaustion of a one-retry queue on PostgreSQL.
