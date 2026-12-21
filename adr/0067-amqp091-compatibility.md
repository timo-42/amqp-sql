# ADR 0067 – AMQP 0-9-1 login, confirms and connection closure

- **Status** Proposed
- **Date** 2026-12-20

## Negotiation

Advertise the product as `amqp-sql`, with the package version and Rust
platform. Preserve the existing capabilities. Keep amqplib's identity
test in the conformance report even though it expects `RabbitMQ`.

Accept PLAIN and AMQPLAIN on 0-9-1. Decode AMQPLAIN as two long-string
entries named LOGIN and PASSWORD in either order. The response omits
the outer table length, as in the
[amqplib credentials encoder](https://github.com/amqp-node/amqplib/blob/v2.4.4/lib/credentials.js).
Reject duplicates, extra fields, malformed lengths, empty values, zero
bytes and invalid UTF-8. Both paths use the same frame limit, admission
control, password verification, grant check and input clearing.
Both mechanisms expose credentials on the wire. The existing loopback
restriction still applies.

The current login backends issue no expiring tokens.
[Connection.UpdateSecret](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/src/rabbit_reader.erl#L1350-L1372)
validates the argument lengths and reason, clears the input, and replies
on channel zero. Follow the [non-expiring backend case](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/src/rabbit_access_control.erl#L405-L427).
This operation neither changes stored credentials nor extends the grant
deadline. A future expiring token mechanism needs its own renewal check.

## Channel outcomes

An empty queue reference requires a declaration on that channel. If
none exists, return 404, following the [queue name shortcut](https://github.com/rabbitmq/rabbitmq-server/blob/v4.2.0/deps/rabbit/src/rabbit_channel.erl#L1019-L1048).
Include a fixed symbolic reply text and the failed method in Channel.Close.
Keep client data and SQL diagnostics out of the reply.

Publish confirmations are serialized. Send a single acknowledgement for
tag one and a cumulative acknowledgement for later successful tags.
Only outstanding tags through the named tag are covered. Nacks are
individual. Earlier outcomes have already been written, and a mandatory
return precedes the confirm. This changes neither the transaction
boundary nor the number of commits. If writes are pipelined in future,
the cumulative tag must stay behind every unresolved transaction.

## Socket closure

After writing Connection.CloseOk, shut down the write half of the socket.
Drain at most one input buffer per event-loop turn, without processing
any more methods. Finish on EOF or the earlier of the existing deadline
and one second after the last write. This prevents a reset discarding
CloseOk when a client has already queued extra channel data.

## Verification

Property tests exercise both credential orders, malformed input, secret
updates, channel errors and confirm flags. Protocol fuzz targets and
instruction benchmarks cover these paths. PostgreSQL tests check real
logins, account rotation, failed commits, per-channel tag ordering and
queued data after close. The upstream amqplib suite exercises the same
operations through its callback and promise APIs.
