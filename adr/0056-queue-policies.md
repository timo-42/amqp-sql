# ADR 0056 – Queue length and overflow policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Store up to 64 ordinary and operator policies combined per virtual host
in schema 35. Each class selects one matching policy by highest signed
priority, then by ascending bytewise name. The effective ready count
limit is the minimum of all supplied limits from the client and the two
winners. Overflow takes the first supplied value in operator, client,
ordinary order, defaulting to drop-head. An operator override of
reject-publish suppresses forward-on-rejection even when the declaration
specified reject-publish-dlx. Clearing the override restores that behavior.

The CLI compiles name patterns with the permission DFA compiler from
ADR 0044. PostgreSQL checks the stored table structure on write and
walks at most 255 input bytes per match. A program occupies at most
4096 bytes. No PostgreSQL regular expression runs on a queue name.
The administrative interface rejects empty patterns. Use .* to match
all queues.

Lock the virtual host before changing policy definitions or declaring
queues. Recompute existing dispatch settings in queue ID order, within
the CLI's five-second statement deadline and 4096-queue update limit.
New queues inherit the current policy within the declaration transaction.
The original queue arguments remain available for equivalence checks
and management responses. Publishers use the effective settings on
the locked dispatch row. There is no policy lookup per message.

Reusing the ready-count trigger in ADR 0025 keeps eviction, priority
selection, byte accounting and dead-letter staging in one transaction.
Reject mode leaves a backlog intact and blocks new admissions until
they fit. A change to drop-head may immediately discard ready messages.
If one update would evict more than 256 messages from a queue, the
entire policy edit fails. An administrator can lower the limit in
stages. Leased deliveries stay leased.

## Verification

The PostgreSQL storage suite exercises concurrent declaration,
migration, policy capacity and regex matching. The policy matcher
harness mutates programs and compares both validation and matching
with a reference interpreter. It measures short and adversarial inputs.
The wire suite covers both protocols, client arguments, virtual host
isolation, restart, quorum queues, dead letters and rollback across
multiple queues.

This decision covers max-length and overflow for queues. Byte limits,
TTL, other policy keys and exchange policies remain open.
