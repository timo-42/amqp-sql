# ADR 0093 – Schedule local subscriptions before a competing pull

- **Status** Proposed
- **Date** 2026-12-20

## Decision

A client can send Basic.Publish followed by Basic.Get on a channel with
a subscription for the same queue. The ordinary push scheduler yields
to queued commands so that cancellation and settlement can make progress.
A stream of pulls could therefore take every message ahead of that
subscription.

After checking read permission, save one resolved queue name and the
pull acknowledgment mode in the connection slot. Before running the
pull, offer up to 16 push attempts to matching subscriptions on the
same connection and channel. Each attempt scans at most 64 slots starting
at the rotation cursor or after the last candidate. PostgreSQL decides
priority, active ownership and eligibility under the ordinary claim lock.
Keep one credit available for a manual pull when considering manual
subscribers. Respect both prefetch limits and channel flow control.

After a successful claim, deliver the committed message before starting
the next operation. Stop offering turns on a zero remaining count.
After a missed claim, allow one different subscriber to compete. When
there is no candidate or the budget runs out, execute the original pull
independently of push credit. A channel error discards the saved request.
Each claim has the database deadline and each delivery uses the ordinary
write deadline. No database transaction spans client writes.

## Verification

Model rotation, prefetch, manual credit, empty claims and the attempt
limit in the consumer properties and fuzz target. Measure a full scan.
Check a fragmented delivery followed by a manual pull with prefetch one,
then replenish credit and repeat with automatic acknowledgment. Run Java
BindingLifecycle, BasicGet and BasicConsume alongside the priority tests.
