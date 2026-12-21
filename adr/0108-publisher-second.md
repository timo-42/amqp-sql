# ADR 0108 – AMQP 1.0 publisher settlement

- **Status** Proposed
- **Date** 2026-12-20

## Decision

[ADR 0143](0143-unsettled-publishers.md) supersedes the restriction on
suspension with outstanding nontransactional publisher outcomes.

Negotiate receiver settle mode `second` on publishing links. Keep management
and transaction control links in mode `first`. Follow the
[Transfer rules](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#type-transfer)
for sender settlement and per-delivery overrides to `first`.

Report the outcome at the existing database completion boundary. For a
transactional transfer the outcome remains provisional until discharge.
In mode `second` send an unsettled outcome and retain the delivery ID,
[delivery tag](0137-publisher-delivery-tags.md) and a monotonic deadline. Deduct one [link credit](0088-publisher-credit.md)
for each retained ID and each incomplete delivery. Detach when the oldest
ID has waited 30 seconds. Other deliveries cannot extend that deadline.
Decline suspension with outstanding IDs until link recovery supports them.

Scan the session's publisher slots for sender settlement, comparing serial
numbers modulo 2^32. Release credit once per matching delivery. Settlement
of a partial delivery leaves the payload reserved until completion or
abort. Return one Flow per affected link, resuming the scan after output
drains under the original write deadline. Settlement and timeout never
change committed messages.

## Verification

Generate mixed settlement modes and wrapped ranges. Exercise repeated
settlement, fragmented transfers, credit exhaustion, continuation across
output buffers and independent deadlines. Pipeline eight transfers with
a deferred PostgreSQL commit failure and consume the seven committed
messages before settling the range. Replay the wrapped window in the
AMQP 1.0 fuzz corpus and instruction benchmark.
