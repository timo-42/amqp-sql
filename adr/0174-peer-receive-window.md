# ADR 0174 – Validate the peer's receive window

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [session Flow validation](0080-session-flow-errors.md) to the
peer's next-incoming-id. Store the last accepted value in the startup
session slot. Initialize it to zero, the broker's initial next-outgoing-id.
An omitted field uses the same initial value.

Count Transfer frames, including continuations, independently of link
credit and delivery settlement. Compute both the number of frames sent
since the last report and the proposed advance from the previous report
using wrapping unsigned subtraction. Accept advances from zero through
the outstanding frame count inclusive. This permits delayed reports,
repeated reports and rollover. A report outside that interval ends the
session with `amqp:session:window-violation` before updating either
window or applying link credit.

Subtract frames still in flight from the advertised incoming window,
saturating at zero. The sum of frames in flight and usable credit fits
in a uint at Begin. Each Transfer moves one unit from credit to frames
in flight. A valid Flow makes the sum the larger of the remaining frame
count and the advertised window. Thus the outstanding span can never
reach a full turn of the counter, even for the largest grant.

## Verification

Generate receive positions around rollover, zero and maximum grants,
repeated reports and advances beyond the last sent frame. Check the
sum invariant in transport fuzzing and benchmark an unsent frame report.
Use a one-frame window and a fragmented PostgreSQL delivery to check
both failure directions, session reuse, claim recovery and continued
service on another session.
