# ADR 0106 – Link-specific returns with Modified

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Honor the AMQP 1.0 [Modified outcome](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-modified)
flag undeliverable-here independently of delivery-failed. The first
prevents another delivery to this receiving link. The second charges
a failed attempt under [ADR 0034](0034-delivery-limits.md).

Schema 57 records the message sequence, queue, dispatcher owner and
generation-bearing subscription token. A suspended receiver retains its
registration. Deleting the registration or outstanding message removes
the exclusion by foreign key cascade. A replacement link with the same
name or wire handle has a different subscription. A Basic.Get or another
consumer may still claim the returned message.

Under the dispatch lock, settle the tagged claim and insert an exclusion
only if the returned row and subscription survive. Commit both changes
together. For transactional dispositions do this at discharge. Rollback
cannot leave an exclusion behind. Retain the normal handling of retired
deliveries and messages removed at their delivery limit.

Use the [ranked selection window](0066-ranked-filters.md) for links with
exclusions, including links without a subject filter. Apply both tests
during the idle probe, competing consumer selection and locked claim.
Preserve single-active ordering. Zero-TTL handoff applies only to newly
appended sequences, which cannot have exclusions.

Bound retained exclusions to 256 per subscription. The ordinary window
exhaustion path reports a link resource error. If concurrent outstanding
claims would exceed the retained limit during settlement, fail the
transaction and recover the claims through link cleanup.

## Verification

Vary both Modified flags in the transport model. Benchmark and fuzz a
range covering all eight slots. Test schema upgrade with a live claim,
rollback, multiple exclusions on one message, subscription replacement,
priority competition, quorum delivery and transactional settlement.
Run Broker-J's modifiedOutcomeWithUndeliverableHere test.
