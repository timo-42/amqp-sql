# ADR 0087 – Dynamic queue lifetime policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [dynamic queues](0086-dynamic-queues.md) with the four lifetime
policies in [AMQP 1.0 Messaging §3.5](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-lifetime-policy).
Accept numeric and symbolic descriptors and echo the selected policy.
A suspended link keeps its membership and cannot switch policies on resume.

| Policy | Delete when |
|---|---|
| DeleteOnClose (default) | The creator is gone |
| DeleteOnNoLinks | The creator and all other AMQP 1.0 links are gone |
| DeleteOnNoMessages | The creator is gone and the queue is empty |
| DeleteOnNoLinksOrMessages | All links are gone and the queue is empty |

Schema 46 preserves the default for existing nodes. Track secondary
Source and Target links for policies that depend on them, keyed by
vhost, broker incarnation, connection and link slot. Use the same
renewal and expiry schedule as the creator. Serialize registration and
release on the queue identity. Free the creator's slot immediately on
release even if the queue survives. Each sweep selects at most one
expired creator and one expired secondary link per vhost and removes
at most one expired secondary per selected queue.

Count ready and leased deliveries. When only messages keep a node alive,
mark its dispatch row. A new link cancels that mark for the combined
policy. A deferred trigger on transitions to empty checks the final
state so a transaction that also replenishes the queue can commit.
Use nonblocking topology locks when entering cleanup from dispatch.
Contention aborts the transaction so deletion and settlement share one
outcome. Use the existing queue cleanup path for all four policies.

## Verification

Exercise both roles, map widths and descriptor encodings with generated
Attach frames, a transport corpus and instruction benchmarks. Test link
suspension across two brokers, incompatible resume, delivery through
0-9-1, bounded lease expiry, purge, rollback and transactional refill.
