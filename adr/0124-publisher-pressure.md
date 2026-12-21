# ADR 0124 – AMQP 0-9-1 publisher notifications for message buffer pressure

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Implement [connection.blocked and connection.unblocked](https://www.rabbitmq.com/docs/connection-blocked)
for the shared message pool in [ADR 0007](0007-overload-backpressure-and-fairness.md).
Advertise the extension in Connection.Start. Require a boolean true
inside the client's capabilities table. A connection becomes eligible
for notifications once the listener accepts its first Basic.Publish method.
Consumers that never publish receive neither notification.

Measure occupied slots at the start of each event-loop turn. Exclude the
single background dead-letter poll's reservation. Enter pressure after
100 ms continuously at or above 90% of configured capacity. Clear pressure
at or below 70%. Use integer comparisons even for a one-slot pool. The
delay avoids notifying on transient use during a single publication.
Expose the current state and cumulative transitions into pressure as
amqp_sql_message_buffer_pressure and amqp_sql_message_buffer_pressure_events_total.

On timer and socket turns, send a channel-zero Connection.Blocked with
the reason `message buffers` once per observed pressure interval. Send
Connection.Unblocked once on recovery. Defer notifications until the
current write, pending reply or content return is complete. Keep reading
the connection, including acknowledgements, cancellation and heartbeats.
Clients should pause new publications. In-flight content keeps its existing
reservation and hard exhaustion still rejects a new reservation with 506.
Queue limits retain their local overflow policy. A blocked connection
gets a monotonic 30-second deadline. If pressure persists, send
Connection.Close with 506 and tear down the transport after the write.
Publishing again cannot extend that deadline.

## Verification

The handshake adds 21 bytes for the capability and keeps the existing
eight writes. Build both complete Start frames at compile time. Exercise
generated pressure sequences, opt-in and deadline behavior, the connection
fuzz target and the handshake and pressure benchmarks.

Reserve nine of ten buffers with incomplete publishes. Check one blocked
notification, acknowledgement processing, no chatter at eight buffers,
recovery at seven, subsequent publication and metrics. Check an idle peer
and a publishing peer without the capability receive no notifications.
