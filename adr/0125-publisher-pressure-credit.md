# ADR 0125 – AMQP 1.0 publisher credit during message buffer pressure

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use the shared message pool watermarks in [ADR 0124](0124-publisher-pressure.md).
When pressure begins, send Flow with zero link credit to each attached
publisher. New publishers start at zero. Keep the incoming session window
open for transfers already in flight, fragments and other links. Keep
management, coordinator and outgoing links independent. Continue to
process dispositions and the usual database outcomes.

Apply the credit limit to every Flow, including echo replies and settlement
updates. On recovery, send the available credit from [ADR 0088](0088-publisher-credit.md)
after deducting partial deliveries and outstanding second-mode settlements
([ADR 0108](0108-publisher-second.md)). Preserve delivery counts. Issue one
unsolicited update per socket or timer turn after pending output drains.
A suspended publisher retains the current limit for reattachment.

Arm an independent monotonic 30-second deadline on withholding credit.
Use the existing link timeout and Detach with `amqp:resource-limit-exceeded`
if pressure persists. Keep partial delivery, suspension, settlement and
Detach deadlines independent.

## Verification

Exercise cross-protocol pressure, new and existing links, subsequent
delivery, wrapped delivery IDs, outstanding settlements, output capacity
failure and recovery. Fuzz credit transitions alongside incoming frames.
Measure a publisher burst during pressure and recovery.

Count AMQP 0-9-1 block notifications in `amqp_sql_publishers_blocked_total`.
Count AMQP 1.0 links entering zero credit due to pressure, including new
attachments during an alarm, in `amqp_sql_publisher_credit_withheld_total`.
Repeated Flow replies during one pause do not increment the counter.
