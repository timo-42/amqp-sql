# ADR 0126 – Reserve PostgreSQL settlement capacity under publisher load

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Apply the existing consumer claim reservation to new AMQP 0-9-1 and
AMQP 1.0 publications, including transactional staging. When at least
two PostgreSQL sessions are online, leave the first idle session for
settlement and control traffic. Declarations, transaction completion,
cleanup and acknowledgements may use that session. Each admission
checks current availability independently of the alarm. When no eligible
session remains, use the existing resource error or unsuccessful
delivery outcome. Never send a positive confirmation before commit.

A maintenance query or dead-letter poll can briefly occupy the last
eligible session. Keep at most one waiting request per listener in
its original receive buffer for up to 100 ms. Disable input on that
socket and check for capacity before launching more background work.
On recovery or expiry, run normal admission once. A disconnect releases
the wait slot. Never replay a request already submitted to PostgreSQL.

Expose the existing startup limit as `--db-connections` (1 to 16,
default 16). With one live session all work shares it. Dedicated capacity
requires at least two live sessions.

Sample PostgreSQL availability on event-loop turns at least 50 ms apart,
independently of metrics. Count busy sessions against online capacity
less the settlement reservation. Start a pressure interval when utilization
samples remain at or above 90% for 100 ms. Clear it at or below 70%.
A configured pool with no online sessions is saturated. A listener
without PostgreSQL does not raise the alarm.

Export `amqp_sql_database_pressure`. Combine the alarm with shared buffer
pressure for [0-9-1 notifications](0124-publisher-pressure.md) and
[1.0 link credit](0125-publisher-pressure-credit.md). Report the reason
`database capacity` when PostgreSQL initiates the block. Prefer the
buffer reason if both alarms are already active. A change of reason
does not extend the deadline or generate another block. Resume only
after both resources recover.

## Verification

Delay two independent commits in a three-session pool. A third publisher
must receive a resource error while an acknowledgement commits before
either publish. Check both protocol notifications, pressure gauges,
confirmed recovery, overlapping alarms, one-session thresholds and
session loss and reconnection. Hold a maintenance lock in a two-session
pool and check both release before the deadline and expiry. Verify exactly
one stored message across those two attempts.
