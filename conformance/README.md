# Conformance

Upstream test suites prove that the broker speaks AMQP 0-9-1 and 1.0
correctly ([ADR 0004](../adr/0004-upstream-conformance-tests.md)). The
[Conformance workflow](../.github/workflows/conformance.yml) runs every suite
against two targets:

- `amqp-sql`, the broker from this repository (debug build, so the
  allocator guard from ADR 0002 aborts on any allocation after startup);
- `rabbitmq`, the pinned RabbitMQ reference (`rabbitmq:4.2`).

## Suites

| Suite | Protocol | Upstream (pinned) | What runs |
|---|---|---|---|
| `omq` | 0-9-1, 1.0, both directions | [rabbitmq/omq](https://github.com/rabbitmq/omq) `v0.60.3` | 8 scenarios: {0-9-1, 1.0} → {0-9-1, 1.0} × {classic, quorum}, 1000 confirmed messages each, gap and out-of-order detection ([`omq_scenarios.py`](omq_scenarios.py)) |
| `go-management` | 1.0 | [rabbitmq/rabbitmq-amqp-go-client](https://github.com/rabbitmq/rabbitmq-amqp-go-client) `v1.6.0` | Queue, exchange and binding test files with the default SASL mechanism ([runner](go-management.sh)) |
| `pika` | 0-9-1 | [pika/pika](https://github.com/pika/pika) `1.5.2` | `tests/acceptance` minus broker-free and TLS files |
| `amqplib` | 0-9-1 | [amqp-node/amqplib](https://github.com/amqp-node/amqplib) `v2.4.4` | `channel_api`, `callback_api`, `connect` tests |
| `java-client` | 0-9-1 | [rabbitmq/rabbitmq-java-client](https://github.com/rabbitmq/rabbitmq-java-client) `v5.38.0` | functional and server tests, including TTL across broker restarts, without TLS or clustering |
| `qpid-interop-test` | 1.0 | [apache/qpid-interop-test](https://github.com/apache/qpid-interop-test) `b8b89ad` (QIT 2.0) | AMQP types across Python Proton, C++ Proton and Rhea; headers; JMS emulation; large content |
| `qpid-broker-j-amqp10` | 1.0 | [apache/qpid-broker-j](https://github.com/apache/qpid-broker-j) `10.1.1` | `protocol-tests-amqp-1-0` against an external broker, with [one patch](patches/qpid-broker-j-brokerspecific-skip.patch) and [excludes](qpid-broker-j-amqp10-excludes.txt) |

Not wired yet: Broker-J `protocol-tests-amqp-0-8` (needs our own 0-9-1
`BrokerAdmin`, ~100 lines), and the QIT .NET / ProtonJ2 / Qpid JMS shims.

### Java restart tests

The pinned Java client calls `rabbitmqctl stop_app` and `start_app` from
`PerMessageTTL.restartingExpiry` and its inherited version in
`PerQueueVsPerMessageTTL`. RabbitMQ administrative commands are outside
the broker scope in ADR 0001. On the amqp-sql job, pass
[`java-restart.sh`](java-restart.sh) as the client's `rabbitmqctl.bin`.
It verifies the test executable, database and process identities, stops
both listeners and starts them on the same store. Only these two commands
are supported. The upstream assertions run unchanged and count toward
the metric. The reference job uses RabbitMQ's own control command.

### Qpid interoperability shims

Use Python Proton 0.40.0 for both brokers. The pinned QIT shim converts
a missing TTL to integer milliseconds. Python Proton 0.41.1 returns
infinity for that field and the conversion raises an exception.
The [Rhea shim patch](patches/qit-rhea-capture.patch) clears captured
SASL and Attach values when the receiver opens. Without that reset the
shim can report the server's SASL mechanism array as the first body.
These harness changes leave the compared message values, assertions
and test selection unchanged.

## The metric

[`report.py`](report.py) reads the JUnit XML of every job and reports, per
suite, how many tests pass on `amqp-sql` next to the RabbitMQ reference. The
table is in the summary of the `report` job; the raw numbers are in the
`conformance-metric` artifact.

| Job | Fails when | Use |
|---|---|---|
| `report` | never | the metric |
| `ratchet` | a suite passes fewer tests than [`baseline.json`](baseline.json) | make this a required check |
| `complete` | any non-excluded test fails on `amqp-sql` | expected to fail until the broker is complete |

**Raising the baseline:** when the `ratchet` job prints "Conformance
improved", commit the JSON it prints as `baseline.json` in the same PR. The
baseline only goes up.

## Excluding a test

Add it to [`exclusions.toml`](exclusions.toml) with one of the reasons ADR
0004 allows (`out-of-scope`, `intentional-limit`, `reference-fails`,
`known-bug` + issue). Excluded failures are counted separately and do not
lower the pass rate. Tests failing on the RabbitMQ reference are listed in
the report as candidates for `reference-fails`.

## Running locally

```sh
cargo build -p amqp-sql --locked
conformance/start-broker.sh amqp-sql target/debug/amqp-sql
conformance/go-management.sh amqp-sql
conformance/omq_scenarios.py ./omq results/omq--amqp-sql.xml
conformance/report.py results
```

For the amqp-sql target, `start-broker.sh` initializes a private PostgreSQL
cluster and migrates it before starting the IPv4 and IPv6 loopback
listeners in test mode. It uses 64 slots of 16 MiB per broker to cover
large messages. The script needs the PostgreSQL 16 or newer
server tools on PATH or in `/usr/lib/postgresql/16/bin`. Run it as an
unprivileged user in an isolated job. Both processes use the same
database. Their PIDs are in `amqp-sql.pid` and the private socket
directory is in `amqp-sql.pgdir`.

## What the suites expect from the broker

Collected while wiring the suites; useful when implementing:

- listen on IPv4 and IPv6 (pika uses `127.0.0.1`, amqplib `::1`);
- 0-9-1 server properties `version` (RabbitMQ-like, e.g. `4.2.0`; the Java
  client fails every test without it), `product`, `platform` and the usual
  RabbitMQ `capabilities`;
- SASL `PLAIN`, `AMQPLAIN`, `ANONYMOUS`; `connection.update-secret`;
- AMQP 1.0 [Open properties](../adr/0166-open-properties.md) with the
  same `product`, `platform` and `version` as AMQP 0-9-1. The Proton
  identity test checks both protocols against the running binary,
  startup log and `amqp_sql_build_info`;
- AMQP 1.0 [anonymous relay](../adr/0169-anonymous-relay.md) for existing
  queues and exchanges through Properties.to, including Broker-J's
  AnonymousTerminusTest and Proton permission and transaction checks;
- AMQP 1.0 `/management` node (RabbitMQ management v2) for queue
  declaration by omq and topology operations by the Go client;
- AMQP 1.0 attach to an unknown plain address auto-creates a queue that
  keeps messages after the sender detaches (QIT, Broker-J), i.e. RabbitMQ's
  v1 address behaviour in addition to the v2 `/queues/...` format;
- `x-*` keys map between 0-9-1 headers and 1.0 message annotations (omq
  cross-protocol gap detection relies on it).

## PostgreSQL integration checks

Schema 44 supports [plain AMQP 1.0 queue names](../adr/0074-plain-queue-addresses.md).
An authorized sender or receiver with configure permission can create
a durable classic queue on Attach. A percent sign is literal in these
names. An explicit `/queues/` path still requires a preexisting queue.

Schema 43 removes unused auto-delete exchanges after unbinding or
deleting a destination. The storage suite compares graphs to a model.
The wire suite covers broken cycles, shared targets and late rollback.
AMQP 0-9-1 checks include invalid frame termination, implicit routing
keys, normalized declaration names, duplicate acknowledgements before
commit and dead-letter count interoperability.

The offline CLI installs the schema in a dedicated database. It runs the
embedded migration through `psql` standard input under GNU `timeout` and uses the
standard libpq environment and password file. Set `PGHOST`, `PGPORT`, `PGUSER`
and `PGDATABASE` to select the target. Use a schema owner with permission to
create a schema. The command checks the primary's durability settings and
rejects incompatible versions. PostgreSQL 16 is the current minimum.

```sh
cargo build --locked -p amqp-sql
target/debug/amqp-sql migrate
```

The storage test suite creates and drops uniquely named databases. Run it
on a test server with a role that can connect to `postgres` and has
`CREATEDB`. It invokes the compiled binary for each migration and checks
queue operations through independent PostgreSQL sessions.

```sh
uv run --with 'psycopg[binary]==3.3.10' conformance/postgres_storage.py target/debug/amqp-sql -v
uv run --with 'psycopg[binary]==3.3.10' conformance/subject_matcher.py target/debug/amqp-sql -v
```

For end-to-end testing, use a local PostgreSQL Unix socket with peer
authentication or an isolated test cluster with trust authentication.
Set `PGHOST` to the absolute socket directory, `PGUSER` to the login role
and `PGDATABASE` to the migrated database. The runtime defaults to port
5432. The AMQP guest account is available only in explicit loopback test
mode. Use `--accounts` for database-backed logins on loopback.

[AMQP 0-9-1](../adr/0067-amqp091-compatibility.md) advertises PLAIN and
AMQPLAIN. Both mechanisms send credentials without transport encryption.
[ANONYMOUS](../adr/0096-basic-sasl-negotiation.md) is available as guest
only with loopback test mode. On failed login, clients that advertise
`authentication_failure_close` receive Connection.Close with code 403.
Other clients see the socket close without a reply. Both outcomes have
the same minimum failure delay.
For these non-expiring logins, Connection.UpdateSecret acknowledges a
valid request without changing the account password or renewing access.
Use `set-password` to rotate the password. Publisher confirmations use
cumulative positive acknowledgements after the first tag on each channel.
Negative acknowledgements always identify one publish.

Publishing clients that advertise [`connection.blocked`](../adr/0124-publisher-pressure.md)
receive a notification after shared message buffer usage stays at 90%
or higher for 100 ms. Pause new publishes until `connection.unblocked`
arrives after usage falls to 70% or lower and database pressure clears.
Acknowledgements, cancellation and heartbeats
remain available. Continuing to publish can exhaust the pool and trigger
a channel error. Sustained pressure closes a notified connection after
30 seconds with code 506. Monitor `amqp_sql_message_buffer_pressure` and
`amqp_sql_message_buffer_pressure_events_total`.

The [PostgreSQL session pool](../adr/0126-database-pressure.md) uses the
same watermarks and delay. Configure `--db-connections` from 1 to 16
(default 16). New publications leave one session for settlement and control
when at least two sessions are online. A single session is shared by all
operations. One request per listener can wait up to 100 ms when a
background query occupies an eligible session. Monitor
`amqp_sql_database_pressure` for the database alarm.
Both alarms must clear before publishing resumes.

[AMQP 1.0 publishers](../adr/0125-publisher-pressure-credit.md) receive zero
link credit during either alarm. Session windows stay open. Credit
resumes automatically after recovery, accounting for outstanding deliveries.
Continued pressure for 30 seconds triggers a resource-limit Detach.
Use `amqp_sql_publishers_blocked_total` for 0-9-1 notifications and
`amqp_sql_publisher_credit_withheld_total` for 1.0 link pauses.

The amqplib `serverProperties` test expects the literal product name
`RabbitMQ`. It remains enabled and fails against the broker's own
`amqp-sql` product name.

```sh
target/debug/amqp-sql serve --test-mode --postgres
```

The following tests start their own brokers. The PostgreSQL suite uses
temporary databases and terminates the broker's database sessions in one
of them to check recovery. It covers named and generated queues, passive
lookup, redeclaration, database rollback at commit and broker restart.
The [statement reuse checks](../adr/0117-publish-statement-reuse.md) use
a temporary Unix socket to invalidate a PostgreSQL statement between
publishes. They also check recovery from a deferred error with the same
SQLSTATE as a stale plan and verify the number of execution attempts.

Exclusive queues belong to the declaring connection across all channels.
Other clients can publish to them. Attempts to declare, inspect, consume,
bind, unbind, purge or delete them from another connection fail with
`RESOURCE_LOCKED` (405). The tests cover local and remote connections,
server-generated names, graceful and abrupt disconnects, idle renewal,
expiry, and rollback of deletion at commit.

[AMQP 0-9-1 transactions](../adr/0038-channel-transactions.md) cover
publishes, acknowledgments, rejections and negative acknowledgments on
one channel. A transaction can hold up to 32 operations and one configured
message slot of encoded work, including routing and SQL overhead. Commit
within 30 seconds of the first staged operation. Overflow or timeout closes
the channel with 506. Rollback leaves deliveries outstanding. Confirm mode
and transaction mode are mutually exclusive.
[Transactional mandatory returns](../adr/0090-transaction-returns-and-recovery.md)
follow a successful commit in publish order before Tx.Commit-Ok.
Deleted default-exchange targets lose their copies even if their names are
reused. Basic.Recover skips deliveries with staged settlements until rollback
or commit.

[AMQP 1.0 local transactions](../adr/0039-local-transactions.md) use a
coordinator target offering `amqp:local-transactions`. Each connection can
declare one transaction at a time and enlist queue or exchange transfers
and consumer dispositions across sessions. The broker applies the same
encoded size and operation limits as for AMQP 0-9-1. The 30-second
deadline starts at declaration. A transactional delivery outcome is
provisional until successful discharge. For [transactional acquisition](../adr/0135-transactional-acquisition.md),
set the Flow property `txn-id` to the declared binary ID on an unsettled
queue receiver. Use that ID for outcomes sent before discharge. Discharge
clears the ID and preserves unused credit. Rollback requeues acquisitions.
If a partial transfer cannot be aborted because the session window is
closed, the broker detaches the affected link. For [stream receivers](../adr/0153-stream-acquisition.md),
rollback rewinds the subscription to the earliest acquired offset still
retained. Commit preserves the cursor. An ordinary Released outcome
does not rewind the stream. For [level 2 stream recovery](../adr/0154-interrupted-stream-acquisition.md),
drain active transactions before upgrading from schema 72. Allow one
additional batch command per durable stream receiver with new acquisitions.
After an interrupted transaction, grant fresh credit for the rolled-back
records. Earlier unsettled deliveries retain their tags and can resume.
Pre-settled receivers cannot acquire within a transaction. Distributed
transactions remain unsupported.
[Foreign binary transaction IDs](../adr/0081-foreign-transaction-ids.md)
receive an unknown-id error. A controller that excludes Rejected receives
a [closing Detach](../adr/0083-coordinator-outcomes.md), which rolls back
its active transaction. Other controllers can still discharge their original ID.

[Idle queue expiry](../adr/0027-queue-expiry.md) accepts `x-expires` in
positive integer milliseconds. A successful declaration or Basic.Get
renews the deadline. Active consumers suspend it. Publishing alone
does not keep a queue alive. Tests cover two brokers, restart, lock
contention and late acknowledgements after the queue name is reused.

[Delivery limits](../adr/0034-delivery-limits.md) accept `x-delivery-limit`
from -1 to 2147483647. Classic queues default to unlimited retries. Quorum queues default to 20.
Use -1 for unlimited retries on either type. An explicit
limit adds Basic headers for failed deliveries and total prior returns.
Requeued Basic.Reject, failed Modified and lost leases consume the failure
budget. Basic.Nack, Basic.Recover, Released and unfailed Modified preserve
it. Exhaustion removes the message from the source queue. AMQP 1.0 delivery-count tracks returns.

[Quorum queues](../adr/0050-quorum-queues.md) use PostgreSQL durability.
Declare a named durable queue with `x-queue-type=quorum` over AMQP 0-9-1.
Both protocols can publish and consume. Returns take precedence in order
of return. Fresh messages use strict priority from 0 to 31 with a default
of 4. The broker ignores a valid `x-max-priority` on these queues.
Exclusive queues, auto-delete, `reject-publish-dlx` and subscriptions
with active global prefetch are unsupported for quorum queues.
Omitting the type is equivalent to `x-queue-type=classic`.

[Classic priority queues](../adr/0033-priority-queues.md) accept an integer
`x-max-priority` from 1 to 255. Both protocols use the same delivery
order. A cycle serves its highest priority first and preserves FIFO order
within a level. Messages arriving during a cycle wait for the next one.
An absent priority counts as zero. Values above the queue maximum retain
their original property and share the highest delivery level.

[Queue length limits](../adr/0025-queue-length.md) support `x-max-length`,
`x-max-length-bytes` and `x-overflow` values `drop-head`,
`reject-publish` and `reject-publish-dlx`. Limits count ready messages and body bytes. Rejection
by one queue can result in a negative confirmation even when other
queues received the message. A publish that needs more than 256 head
evictions per queue rolls back.

[Message expiry](../adr/0026-message-expiry.md) supports queue
`x-message-ttl`, Basic expiration and AMQP 1.0 header `ttl`.
Tests cover fanout, remaining lifetime across protocols, requeue,
restart, dispatch takeover, rollback and the 64-message cleanup limit.
A [zero lifetime](../adr/0089-zero-ttl-handoff.md) permits one handoff
to an eligible waiting consumer when the queue has no ready backlog.
The selected consumer has up to 250 ms to claim it. Without a waiting
consumer or after requeue, the message expires immediately. Older rows
retain no deadline.

[Dead-lettering](../adr/0035-dead-letter-exchanges.md) supports
`x-dead-letter-exchange` and an optional `x-dead-letter-routing-key`.
Rejection without requeue, expiration, delivery limit exhaustion and
head eviction can forward messages. Use `reject-publish-dlx` to forward
rejected incoming copies. Basic deliveries carry `x-death`. AMQP 1.0
deliveries carry `x-opt-deaths`. Republished Basic messages can carry
[legacy history](../adr/0119-republished-death-history.md). The broker
combines counts by queue and reason, retaining up to 16 entries. These
counts can include client input. The broker uses its own stored path
for cycle detection and its own counters for delivery limits.

Missing destinations and messages too
large after adding history remain pending. A full pending queue rolls
back further staging. Deleting the source removes its pending entries.
After a nontransactional Basic.Reject or Basic.Nack commits, the broker
[attempts up to 32 forwards](../adr/0095-settlement-forwarding.md)
before processing the next request on that connection. This includes
messages evicted when requeueing fills a queue. New attempts stop after
one second, on failure or under resource pressure. Background processing
handles remaining entries and transactional settlements. An idle worker
checks for due entries every 25 ms and can sweep one expired queue.
After a missing route, the [worker checks other entries](../adr/0118-dead-letter-scheduling.md)
after 5 ms. The original entry stays pending for its one-second retry.

[Absolute expiry](../adr/0028-absolute-expiry.md) supports AMQP 1.0
`absolute-expiry-time`. The earliest deadline applies to each queue.
AMQP 1.0 delivery retains the absolute timestamp and reports the
remaining TTL. Tests cover requeue through Basic.Get, graph fanout,
fragmented messages, restart and subsequent messages without expiry.

```sh
uv run --with 'psycopg[binary]==3.3.10' --with pika==1.3.2 --with python-qpid-proton==0.40.0 conformance/postgres_queues.py target/debug/amqp-sql -v
```

Run connection negotiation checks independently of PostgreSQL.

```sh
uv run --with pika==1.3.2 conformance/pika_connection.py target/debug/amqp-sql -v
```

### AMQP 1.0 transport

Run the Apache Qpid Proton and raw frame tests on the same listener.

```sh
uv run --with pika==1.3.2 --with python-qpid-proton==0.40.0 conformance/proton_connection.py target/debug/amqp-sql -v
```

The loopback test broker accepts SASL PLAIN with guest/guest and
[ANONYMOUS](../adr/0053-anonymous-test-login.md) as the same guest.
Account listeners offer only PLAIN. By default a direct AMQP 1.0 header
receives the SASL header and the socket closes. To allow direct connections
as guest, use [`--test-mode --allow-direct-amqp10`](../adr/0097-direct-amqp10.md)
on loopback. Direct connections share the SASL admission limits. The
ordinary listener continues to deny authentication. A hostname beginning with
`vhost:` selects a vhost as in [RabbitMQ](https://www.rabbitmq.com/docs/amqp).
Only `/` is authorized for the guest.

[Heartbeat writes](../adr/0134-heartbeats-during-commit.md) continue while
PostgreSQL commits channel or session quota changes and receiver cleanup.
Both protocols keep the reply behind the commit and preserve the socket
write deadline across partial heartbeat writes.

The tests cover Open, Begin, End, Close, channel reuse, idle heartbeats,
the 512-byte pre-open frame limit and authentication failures. Session
and link slots are allocated at startup. Native TLS upgrades remain
pending. For direct AMQPS, see [TLS termination](../adr/0129-tls-proxy.md)
and [certificate authentication](../adr/0130-certificate-authentication.md).
Unsupported performatives currently trigger a connection Close.
[Transport errors](../adr/0079-amqp10-transport-errors.md) include a
framing error for out-of-range channels and undersized frame limits.
Malformed performatives that reach the connection handler receive a
decode error. After Open, an [invalid frame prefix](../adr/0098-corrupt-frame-prefix.md)
causes a framing-error Close and disconnect without reading the body.
Before Open, invalid sizes, offsets and types still end the socket immediately.
The broker assigns [link handles independently](../adr/0139-directional-handles.md)
in each direction. Clients may use any unsigned 32-bit handle. The configured
link pool still bounds the number of simultaneous links. Exhausting the
peer's handle range ends only that session.
[Flow errors](../adr/0080-session-flow-errors.md) involving unknown
handles, rewinds or ambiguous half-range jumps end only the affected session.
Forward transfer numbers update the session even when draining an empty queue.
The [peer receive position](../adr/0174-peer-receive-window.md) may repeat
or advance through frames already sent. The broker deducts frames still
in flight from each new window. Reporting unsent frames or moving backward
ends the session with `amqp:session:window-violation`.
If a receiver reports progress on a fragmented delivery with its session
window exhausted, the broker [requests a window update](../adr/0123-fragment-window-update.md)
once. It waits for a new session window before sending another fragment.
A receiver may [settle a delivery early](../adr/0133-early-dispositions.md).
The broker commits the disposition and finishes sending the remaining
bytes as the session window permits. The original delivery deadline still
bounds a stalled transfer.
The same [session cleanup](../adr/0088-publisher-credit.md) applies to
unknown Transfer and Detach handles and conflicting Attach handles.

[Management links](../adr/0051-amqp10-management.md) support PUT, GET and
DELETE on `/queues/{percent-encoded-name}` and DELETE on its `/messages`
subresource to purge ready messages. Use two settled links named alike
on the same session at `/management`, with the boolean property `paired`.
Requests use a message ID, reply-to `$me`, the path as address and the
verb as subject. PUT accepts an AMQP value map with optional `durable`
(default true), `exclusive`, `auto_delete` and `arguments`. GET reports
stored queue settings and counts. PUT and GET include the effective
`x-queue-type` in the arguments. [Replies](../adr/0140-management-fragments.md)
can span up to eight Transfers and carry up to 3800 encoded bytes, subject
to the peer's message limit and the configured message slot width. One
link credit covers the entire reply. Reopen the session window to receive
remaining fragments. A [drain request](../adr/0141-management-drain.md)
returns unused credit immediately on an idle response link. If a reply
is in progress, the broker finishes its last fragment before returning
credit. Management links do not persist unsettled deliveries.

[Queue metadata](../adr/0055-queue-metadata.md) includes scalar application
arguments, [flat lists of scalars](../adr/0092-queue-argument-equivalence.md)
and the optional `x-queue-leader-locator` value `client-local`,
`balanced` or `random`. These share a limit of 16 fields and 256 Basic
field-table bytes. Basic redeclarations preserve the original metadata.
Management PUT rejects conflicting metadata. The broker reports one logical member, identified by
the persistent database UUID, as the queue leader. All listeners sharing
the store report the same member. A reconnect to another broker UUID fails
even if the vhost ID matches.

[Topology management](../adr/0052-amqp10-topology.md) supports PUT and
DELETE on `/exchanges/{name}`. POST a map with `source`, `destination_queue`
or `destination_exchange`, `binding_key` and optional `arguments` to
`/bindings`. GET `/bindings?src={source}&dstq={queue}&key={key}` to list
matching bindings. Use `dste` for exchange destinations. Percent-encode
each value separately. DELETE the exact `location` returned for a binding.
Empty `args=` selects only the empty field table. A lookup exceeding 16
rows, 1024 bytes of length-prefixed tables or the reply limit returns 413.

With PostgreSQL enabled, Proton can send to an existing queue at
`/queues/{percent-encoded-name}`. The queue suite checks binary messages
consumed by Pika, a failed commit followed by a retry, missing targets and
deletion followed by recreation. The [publisher window](../adr/0088-publisher-credit.md)
admits eight transfers per session and eight deliveries per sending link.
A burst test rolls back the fourth publish at commit and verifies FIFO
order for the other seven deliveries. Successful nontransactional
pre-settled deliveries use the same periodic credit updates as unsettled
deliveries. A direct connection test sends eight transfers, waits for
credit and pipelines the last transfer with Close.
With [receiver settle mode second](../adr/0108-publisher-second.md),
each unsettled outcome holds one credit and its
[delivery tag](../adr/0137-publisher-delivery-tags.md) until the sender
settles it. Reusing an outstanding tag on that link or sending a tag
longer than 32 bytes causes Detach before publication. Different links
may use the same tag. After an [error Detach](../adr/0138-errant-links.md),
reply with Detach. Further use of the failed handle or its outstanding
delivery IDs ends that session with `amqp:session:errant-link`.
An [invalid disposition](../adr/0173-disposition-errors.md) ends only its
session. A range spanning half the delivery number space or more gets
`amqp:invalid-field`. Settling a Received state or prematurely settling an
outstanding delivery in receiver mode second gets `amqp:illegal-state`.
A receiver can have one [initial credit grant](../adr/0156-refused-source-credit.md)
in flight when the broker refuses a Source. The peer must still detach.
The broker detaches the link after 30 seconds without settlement.
The burst test also checks that sender settlement restores credit after
the committed messages have already been consumed.
Proton senders can also target [named exchanges](../adr/0023-amqp10-exchanges.md)
at `/exchanges/{name}/{key}`. When the key segment is absent, the broker
uses the message subject or an empty key. Unroutable transfers receive
Released. Tests cover graph routing, header matching, rollback and stale
links after exchange recreation.

Data, AMQP Sequence and AMQP Value messages may span multiple transfers.
A single Data or binary Value without a footer maps to plain Basic bytes.
For a binary Value, retain the boolean Basic header
[`x-amqp-binary-value`](../adr/0172-binary-values.md) when forwarding.
Unmarked raw bytes, including older stored messages, deliver as Data.
[An omitted body](../adr/0075-omitted-body.md) after header or property
sections becomes an AMQP Value containing null on delivery. Empty binary
data remains distinct. The Basic boolean header
[`x-amqp-first-acquirer`](../adr/0077-first-acquirer.md) carries a true
first-acquirer flag, which clears on AMQP 1.0 redelivery.
Other bodies retain their encoded sections and optional footer under Basic
type `amqp-1.0`. The PostgreSQL suite checks Proton and Pika forwarding,
byte preservation on a raw link and rejection of malformed marked bodies.
See [ADR 0061](../adr/0061-typed-bodies.md) for section limits.
The default 1 MiB maximum
includes AMQP 1.0 section encodings. Each partial delivery reserves a
shared message slot for up to 30 seconds. Raw frame tests cover interleaved
links, zero credit during assembly, aborts and oversize messages.
Proton receivers can subscribe to the same queue addresses. Each receiver
link allows [eight unsettled messages](../adr/0084-unsettled-deliveries.md).
Tests cover slot reuse, per-delivery expiry, multi-frame delivery from
Pika, acceptance, rejection, release, cancellation, a disposition spanning
two links and failed settlement at commit. A sender and a receiver can
share one session and use the same link name in opposite directions.

[Bidirectional conversion](../adr/0022-message-properties.md) supports delivery mode,
priority, content type and encoding, [message and correlation IDs](../adr/0062-message-identifiers.md)
as strings, UUIDs, unsigned longs or binary values,
user ID, queue reply-to, app ID and [millisecond creation time](../adr/0171-creation-time.md).
[Addresses and groups](../adr/0063-message-addresses.md) use reserved
Basic headers. The suite checks that the original subject survives a restart
and that neither the destination property nor incoming delivery annotations
redirect a fixed target. Other flat headers
map to application properties and `x-` annotations. The suite checks
`traceparent` and `tracestate` across both protocols and requeue.
Unsupported metadata causes link cancellation before append on publish
or requeue on delivery.

The [publisher user ID](../adr/0069-validated-user-id.md) is optional.
If set, it must match the authenticated username exactly. A mismatch
closes the Basic channel with 406. An AMQP 1.0 sender gets
`amqp:unauthorized-access` on Detach or, for an unsettled relay that
supports Rejected, in the delivery outcome. No user tag bypasses this check. Dead lettering
preserves the original value. A client republishing someone else's message
must remove the user ID or use its own. Messages stored before this check
was introduced can still contain unverified values.

[Queue source settlement](../adr/0024-amqp10-settlement.md) supports
pre-settled transfers and receiver modes first and second. For at-most-once
delivery the broker validates the encoding and commits removal before
sending the first frame. Disconnecting after that point can lose the
message. Tests cover a disconnect during a fragmented transfer and a
deferred failure at commit.

Unsettled queue sources advertise a [default outcome](../adr/0105-source-default-outcome.md)
of Modified with delivery-failed set. When a receiver settles a delivery
without a terminal outcome in mode first, the message returns to the
queue and counts towards the delivery limit. An unsettled disposition
without state leaves the claim and its deadline unchanged.

[Modified with undeliverable-here](../adr/0106-undeliverable-here.md) returns
a message for other consumers. The same receiving link skips that message,
including after suspension and reattachment. The delivery-failed flag
controls retry accounting independently. Each subscription can retain up
to 256 exclusions.

[Modified message annotations](../adr/0107-modified-annotations.md) add or
replace scalar `x-` fields on the returned queue copy. Updates survive
restart and dead-letter forwarding. Routing keys, mapped message properties,
retry counters and death history are reserved. The merged Basic properties
must fit 4076 bytes and 256 table entries. Stop older listeners and run
`amqp-sql migrate` to install schema 76.

[Dynamic queues](../adr/0086-dynamic-queues.md) support AMQP 1.0 Source
and Target creation with DeleteOnClose by default. The broker supplies a queue
address after the declaration commits. The creating link needs configure
permission and either read or write permission on the generated
`amq.dyn-` name. Other authorized links may use the same queue.
A non-closing Detach can suspend a link. The [lifetime policy](../adr/0087-dynamic-lifetimes.md)
can also require the last AMQP 1.0 link to close (DeleteOnNoLinks),
the creator to close and all messages to settle (DeleteOnNoMessages),
or both an empty queue and zero links (DeleteOnNoLinksOrMessages).
Links on other brokers sharing the database count toward this decision.
The [dynamic node properties](../adr/0136-dynamic-distribution-modes.md)
report `move` in `supported-dist-modes`. A peer can request `move` as a
symbol or in a symbol array alongside the lifetime policy. A request
including `copy` receives a Detach before queue creation.

[Receiver suspension](../adr/0085-receiver-suspension.md) retains a
queue receiver for up to 30 seconds. Non-closing Detach releases the
handle. Resume with the same directional name, source settings and
complete unsettled tag set, then supply fresh credit.
A null state or [Received](../adr/0157-received-recovery.md) requests
[payload replay](../adr/0151-receiver-payload-replay.md) from byte zero.
Ignore any prefix already received. A clean non-closing Detach can
interrupt an unsettled transfer without active acquisition credit.
Use the new delivery ID from the resumed Transfer for settlement.
The tag and acknowledgment deadline stay the same. If retention removed
a stream record, the link closes with `amqp:resource-deleted`.
For [terminal outcomes](../adr/0150-receiver-terminal-resume.md), supply
Accepted, Released, Rejected or Modified without annotation changes.
Each committed settlement produces a payload-free resumed Transfer with
the original tag and a new delivery ID. Grant session window and link
credit for these transfers. Use ordinary Disposition for transactional
settlements and annotation updates.

[Cross-session recovery](../adr/0131-cross-session-links.md) allows an
idle suspended receiver to move between sessions on the same connection.
Settle outstanding receiver deliveries on their original session first. A receiver requesting `connection-close` source
expiry can also resume within the suspension deadline after clean session
End if it has no partial or unsettled delivery. After connection loss or
broker restart, attach again with fresh credit. Use distinct names for
simultaneously active links in the same direction across all sessions.

[Fixed queue and exchange publishers](../adr/0142-fixed-publisher-recovery.md)
can also move between sessions after a non-closing Detach. Finish partial
transfers first. Resume within 30 seconds with the same name, target
address, expiry and settlement modes. A target with `connection-close`
expiry also survives clean session End. Recreating the queue or exchange
invalidates the original target ID.

[Dynamic queue publishers](../adr/0145-dynamic-publisher-recovery.md)
can also move between sessions and retain committed outcomes. Repeat the
dynamic Target request with the same lifetime and no address to recover
the generated queue. Other publishers repeat its address. Both retain
their membership after clean session End with `connection-close` expiry.
A Target with `link-detach` expiry closes on Detach.

For [unsettled second-mode publications](../adr/0143-unsettled-publishers.md),
send a complete unsettled map with up to eight distinct delivery tags.
Resume matching tags with fresh session delivery IDs and `resume=true`.
The broker returns the original Accepted or Released outcome without
publishing again. [Fragmented replays](../adr/0144-replay-fragments.md)
count toward the same message size limit without occupying a shared
message buffer. The original 30-second settlement deadline still applies.
Omit the map only when no outcomes remain. An empty map retires all
outstanding tags. Recovery returns terminal outcomes only.
Only level 2 publisher links retain these outcomes across connections.

[Durable queue publishers](../adr/0146-durable-targets.md) can request
Target durability `configuration` (1), expiry policy `never` and timeout
zero. Use an existing durable queue without exclusive ownership or
auto-delete. [Named exchanges](../adr/0147-durable-exchanges.md) must
be durable, non-internal and have auto-delete disabled. Reconnect with
the same account, container ID, link name, target and settlement modes.
For exchanges, repeat the same decoded routing key or continue using
subject routing. A trailing slash selects a fixed empty key.
Bindings are resolved at publication time. For level 1, omit the unsettled
map or send an empty one.
Only the configuration survives connection loss. A closing Detach removes
it. After a crash the old lease may take up to 60 seconds to expire.
The per-host limit on saved publisher configurations equals the configured
consumer limit. A transaction rolls back if the publisher loses its lease
or its slot is reassigned before discharge.

For [durable publisher outcomes](../adr/0148-durable-outcomes.md), use
Target durability `unsettled-state` (2) with the same node and expiry
requirements, sender settle mode unsettled or mixed, and receiver settle
mode second. After reconnecting, include every outstanding tag in the
Attach map. Match the returned outcomes by tag, then resume and settle
them with fresh session delivery IDs. Tags omitted from a complete map
are retired. Sending a fresh message with a retired tag publishes it again.
The broker stores up to eight outcomes with each target and commits
settlement before restoring credit. Pre-settled and first-mode transfers
leave no recoverable result.

For [transactional publications](../adr/0149-transactional-outcomes.md),
a provisional Accepted inside a transactional state still depends on
discharge. If the connection breaks, include the outstanding tag with
null or its former transactional state in the Attach map. A committed
publication recovers as Accepted. An abandoned or rolled back publication
recovers as Released. The previous transaction cannot be resumed.

[Durable receivers](../adr/0132-durable-receivers.md) can request
Source durability `configuration` (1) with expiry policy `never` and zero
timeout on an existing durable, nonexclusive queue without auto-delete.
Reconnect with the same account, container ID, link name and Source
settings. Supply no unsettled tags. The previous registration must have
closed or its lease expired. Streams resume at the earliest outstanding
offset still retained, or the next unread position. Later settled messages
can replay across a gap. A closing Detach deletes the saved configuration.

[Durable stream receivers](../adr/0152-durable-stream-windows.md)
can request Source durability `unsettled-state` (2) with the same identity
and expiry requirements. Use unsettled or mixed sender settlement.
Stop old listeners and migrate to schema 76 first. Each delivery tag is
the eight-byte big-endian stream offset. Reconnect with a complete map
of outstanding tags and supply fresh credit. A null state requests
payload replay. The broker processes terminal outcomes first. A record
committed to the delivery window before the peer saw it arrives with
resume false. Settle using the new delivery ID. Up to eight offsets
survive restart, subject to stream retention.

[Durable work-queue receivers](../adr/0158-durable-work-queues.md) use
the same level 2 settings on classic, priority and quorum queues. Store
each opaque eight-byte delivery tag until settlement. Reattach with
the same identity and fresh credit. The broker replays a null or
Received state from byte zero. A transfer missing from your map arrives
with resume clear. The new session uses fresh delivery IDs.

Up to eight unsettled messages per source remain reserved across
disconnects and restarts. They count toward live storage and can keep
log partitions in use. Queue purge leaves them reserved. Close the link
with a closing Detach to discard its saved configuration and release
remaining claims through normal cleanup. Transactional acquisitions
survive only after successful discharge.

[Exact](../adr/0064-exact-subject-filters.md) and
[topic](../adr/0065-topic-subject-filters.md) filters on classic FIFO,
[classic priority and quorum](../adr/0066-ranked-filters.md) queue sources
match the message subject or, if absent, the routing key. Use the topic
descriptor for patterns such as `orders.*.#.ready`. The exact descriptor
treats wildcard characters literally.

Schema 42 searches in delivery order, including classic priority cycles
and quorum returns. Skipped messages remain ready across restart and
retain their first-delivery status. The broker detaches the filtered link
with `amqp:resource-limit-exceeded` if the first 256 ready entries contain
no match and more entries remain, or if a claim would leave more than
255 skipped messages across all priority levels. Other consumers can
still drain the queue.

[AMQP property filter expressions](../adr/0170-filter-expressions.md)
work on queues and streams. A Proton receiver can combine
`Described(symbol("amqp:properties-filter"), {symbol("subject"): "&p:Order"})`
with `Described(symbol("amqp:application-properties-filter"), {"region": "emea"})`
under distinct symbol keys in the Source filter map. Both conditions must
match. Standard fields currently include `subject`, `to` and
`reply-to-group-id`. Application values support text, booleans and numbers.
Use `&p:` for a prefix, `&s:` for a suffix and `&&` for a literal leading
ampersand. A stream offset may accompany either or both maps. Keep the
combined map payload and compiled program within 255 bytes each.

[JMS selectors](../adr/0100-jms-type-selectors.md) support string comparisons
on `JMSType` using `=`, `<>`, `IN` and `NOT IN`. For example, a Proton
receiver with `Selector("JMSType IN ('orders', 'returns')")` selects
either subject. The same routing key fallback and search limits apply.
[Boolean combinations](../adr/0101-boolean-selectors.md) support NOT, AND
and OR in decreasing precedence, parentheses, TRUE and FALSE. For example,
`JMSType IN ('orders', 'returns') AND NOT (JMSType = 'returns')`
matches only orders. Escape a quote by doubling it.

[Standard header selectors](../adr/0111-selector-headers.md) also accept
`JMSPriority`, `JMSDeliveryMode`, `JMSTimestamp`, `JMSMessageID` and
`JMSCorrelationID`. For example,
`JMSPriority >= 5 AND JMSDeliveryMode = 'PERSISTENT'` tests the original
priority and durability. The defaults are 4 and `NON_PERSISTENT`.
[Creation times](../adr/0171-creation-time.md) retain millisecond precision
and default to zero in selectors. Basic timestamps remain whole seconds.
For fractional seconds preserve the integer `x-amqp-creation-time` header
when forwarding. Before the Unix epoch only that header is present.
Clear or replace it when changing the timestamp. Stop older listeners
and migrate to schema 76 before using this mapping.
Missing IDs match `IS NULL`. UUIDs use lowercase hexadecimal and
unsigned IDs use decimal strings. Same-named application properties
cannot override these headers.

[Application-property selectors](../adr/0103-property-selectors.md) also
match Basic headers. For example, `Selector("color IN ('red','blue') AND qty >= 10 AND paid = TRUE")`
requires a matching string, integer and boolean. Property names are
case-sensitive ASCII identifiers. Use `IS NULL` to match missing or null
properties. Comparisons with missing values or incompatible types yield
unknown, including under NOT. Only a true result selects a message.

[Patterns and ranges](../adr/0104-selector-patterns.md) support expressions
such as `JMSType LIKE 'order.%' AND qty BETWEEN -3 AND 3`. Both endpoints
are inclusive. Use `color NOT LIKE 'red!_%' ESCAPE '!'` to exclude strings
beginning with a literal `red_`. An unescaped underscore matches one
Unicode scalar and a percent matches any number. Invalid UTF-8 in a Basic
string yields unknown for LIKE.

[Integer arithmetic](../adr/0109-selector-arithmetic.md) works on either
side of a comparison and in range endpoints. For example,
`(total - fee) * qty BETWEEN 10 * qty AND budget` tests the adjusted total.
Use parentheses, unary signs and `+`, `-`, `*` or `/`. Integer division
truncates toward zero. A zero divisor yields unknown. Integer operations
wrap at 32 bits or 64 bits when a wider operand participates. For property
equality, `zone = region` also compares two strings or two booleans.

[Floating-point selectors](../adr/0110-selector-floating.md) accept decimal
and scientific literals such as `price * qty BETWEEN 3.75 AND 4e0`.
Literals with a decimal point or exponent use double precision. A
single-precision field can differ from a double literal with the same
printed value. NaN and infinity properties count as present but yield
unknown in numeric comparisons. Floating-point range errors also yield
unknown for the affected operation.

Expressions and compiled programs each have a 255-byte limit. Invalid
syntax and out-of-range literals cause a link error at Attach.
Property selection on a Basic property block larger than 8192 bytes fails
with a link resource error before claiming the message.

### Direct Reply-To

[Direct Reply-To](../adr/0037-direct-reply-to.md) supports AMQP 0-9-1
automatic-ack consumers on `amq.rabbitmq.reply-to` and settled dynamic
AMQP 1.0 sources with `rabbitmq:volatile-queue`. AMQP 0-9-1 requests
must use the consuming channel. Responders publish through the default
exchange or attach to the generated `/queues/` address. Tests exercise
both protocol directions and two instances sharing PostgreSQL.

Replies are at most once. One reply can be in flight per address for
up to two seconds. An unavailable requester can lose a reply even after
the responder received a positive confirmation. Use an ordinary queue
for replies that must survive disconnects.

### Publisher confirms

The PostgreSQL-backed loopback listener accepts AMQP 0-9-1 publishes to
the default exchange and named direct, fanout, topic, headers and local random exchanges in `/`.
The default exchange uses the queue name as its routing key.
The queue suite checks independent confirm sequences on interleaved
channels, empty and multi-frame messages, mandatory returns, deferred
commit failures, and oversized content. It verifies the stored bytes from
a second PostgreSQL session.

### Sender-selected distribution

[Multi-key routing](../adr/0029-sender-selected-distribution.md) accepts
up to 16 additional routing keys of at most 255 bytes each. Use arrays
of long strings in Basic `CC` and `BCC` headers or a list of strings in
the AMQP 1.0 `x-cc` message annotation. BCC is removed before persistence
and mandatory return. A queue matching several keys receives one copy.
Tests cover duplicate keys, graph routing, malformed arrays, stale links,
deferred rollback and conversion between Pika and Proton.

### Exchange and queue bindings

Named exchanges support active and passive declarations, deletion, and
binding or unbinding queues and other exchanges. Nonempty binding
argument tables are supported for headers sources.
An exchange binding forwards the full routing key set. Internal exchanges
accept messages routed from another exchange. The
broker matches bindings in batches of up to eight and sends at most one copy
per queue. A concurrent binding change invalidates the routing snapshot
and rolls back the publish. A confirmed publisher receives a nack on
definite rollback.

PostgreSQL [reuses the lookup plan](../adr/0122-route-snapshot.md) for
named exchanges. Each lookup reads current bindings. The storage suite
measures buffer accesses for one matching key among 16,384 direct bindings.

The queue and storage suites check persistence, overlapping topic patterns,
unroutable returns, cycles, converging paths, stale downstream revisions
and all-or-nothing fanout.

[Ordinary application fields](../adr/0076-exchange-application-fields.md)
on Basic exchange declarations are validated but do not participate in
equivalence checks. The alternate exchange and `x-` fields still do.

[Alternate exchanges](../adr/0032-alternate-exchanges.md) use the
`alternate-exchange` declaration argument. When no binding matches at an
exchange, both protocols follow its named alternate with the original
keys and properties. A missing target or a cycle ends that branch.
Routing to a queue through a fallback satisfies a mandatory publish.

[Modulus hash exchanges](../adr/0094-modulus-hash-exchange.md) use the
`x-modulus-hash` type. With fixed bindings, the same routing key list
always selects the same destination across listener restarts. Each distinct
binding adds one slot, regardless of its key. Adding or removing a binding
can redistribute existing keys. Stop older listeners and run
`amqp-sql migrate` to install schema 76.

[Local random exchanges](../adr/0054-local-random-exchange.md) use the
`x-local-random` type. Bind classic queues with empty keys. One bound queue
receives each routed message, regardless of the publish key. All queues in
the shared PostgreSQL vhost are local. Exchange declarations preserve
opaque `x-*` metadata without activating plugin behavior.

### Headers exchanges

The predeclared `amq.headers` and `amq.match` exchanges and named headers
exchanges support `x-match` values `all` (the default), `any`, `all-with-x`
and `any-with-x`. Void values test for presence. The broker sorts top-level
binding keys before insertion or removal. It preserves message properties
byte for byte. Nested values compare in wire order.

Binding argument payloads are limited to 2,048 bytes. Headers matching
supports 256 distinct top-level fields per table. See
[ADR 0018](../adr/0018-headers-exchanges.md) for sizing and tests.

### Purge and deletion

`queue.purge` removes ready messages, including returned deliveries, and
leaves unsettled deliveries available for acknowledgment or requeue.
`queue.delete` supports the if-unused and if-empty conditions. The suites
verify that deleting and recreating a queue cannot transfer subscriptions,
bindings or unsettled messages to the replacement. They also check delayed
commit failures, segment reclamation and server cancellation notifications.

### Stream queues

Stop existing brokers and run `amqp-sql migrate` to install schema 76.
A stream keeps its records after acknowledgement. For example, with a
Pika channel named `ch`, declare a shared stream, publish and read from
the first retained offset.

```python
ch.queue_declare("events", durable=True, arguments={
    "x-queue-type": "stream", "x-max-age": "1D", "x-max-length-bytes": 1048576,
})
ch.confirm_delivery()
ch.basic_publish("", "events", b"event")
ch.basic_qos(prefetch_count=10)

def receive(channel, method, properties, body):
    print(properties.headers["x-stream-offset"], body)
    channel.basic_ack(method.delivery_tag)

ch.basic_consume("events", receive, arguments={"x-stream-offset": "first"})
ch.start_consuming()
```

Omit the offset or choose `next` to read new records. Use `last` for the
latest retained record, a nonnegative integer for an absolute position,
an AMQP timestamp for arrival time, or an interval such as `30m`. Reattach
with a saved position to replay. Slow readers can skip records removed
by age or total body-byte retention. Configure retention to stay within
the broker storage budget. AMQP 0-9-1 readers need manual acknowledgement
and per-consumer QoS. See [ADR 0114](../adr/0114-retained-streams.md).

Change retention on existing streams or set defaults for future declarations
with a policy scoped to `streams`. For example, these commands retain a day
of events subject to a 16 MiB body limit.

```sh
amqp-sql set-stream-policy / history '^events$' 10 --max-age 1D
amqp-sql set-operator-stream-policy / ceiling '^events$' 10 --max-length-bytes 16777216
amqp-sql list-stream-policies /
amqp-sql list-operator-stream-policies /
```

A regular stream policy can override either declared limit. An operator
policy can further restrict bytes. Use `clear-stream-policy / history`
or `clear-operator-stream-policy / ceiling` to remove these rules. Previously
evicted records stay inaccessible. The change rolls back if a stream requires
more than 256 synchronous byte evictions. Reduce the limit in stages in that
case. See [ADR 0116](../adr/0116-stream-policies.md).

For AMQP 1.0, use a queue source such as `/queues/events` and grant link
credit. An unfiltered receiver starts at the tail when it attaches.
To replay from a saved position, send one symbol-keyed source filter with
descriptor `rabbitmq:stream-offset-spec` and an integer offset. The filter
also accepts timestamps and the string or symbol forms above. Read the
position from the `x-stream-offset` message annotation. For example, with
a Python Proton blocking connection named `client`, read from the start.

```python
from proton import Described, symbol
from proton.reactor import LinkOption

class FromStart(LinkOption):
    def apply(self, link):
        link.source.filter.put_object({
            symbol("cursor"): Described(symbol("rabbitmq:stream-offset-spec"), "first")
        })

reader = client.create_receiver("/queues/events", options=FromStart(), credit=1)
message = reader.receive(timeout=5)
print(message.annotations[symbol("x-stream-offset")], message.body)
reader.accept()
reader.close()
```

To [select stream records](../adr/0155-stream-selection.md), add one exact
subject, topic pattern or JMS selector under a distinct key in the same
filter map. For example, use the following map inside `apply` to read
retained orders worth at least 100.

```python
link.source.filter.put_object({
    symbol("cursor"): Described(symbol("rabbitmq:stream-offset-spec"), "first"),
    symbol("orders"): Described(symbol("apache.org:selector-filter:string"),
                                "JMSType = 'order' AND amount >= 100"),
})
```

Omit the cursor to start at the tail. Each reader advances independently.
The broker checks up to 256 records per database request and preserves
credit across requests. The predicate value and the complete encoded
cursor entry together must fit in 255 bytes. A durable configuration
must fit in 336 bytes. Reattach with the same keys and offset encoding.

Releasing a delivery advances the reader just like accepting it. Both
leave the record available for replay. See [ADR 0115](../adr/0115-stream-receivers.md).

### Pull deliveries

The queue suite exercises `basic.get`, including the last
declared queue when the name is empty, auto-ack, manual acknowledgments,
negative acknowledgments, rejections and redelivery. A deferred failure at
commit must leave the message available without sending a delivery.

[Local subscriptions](../adr/0093-competing-pulls.md) on the same channel
and queue can take up to 16 push turns before a competing pull. The pull
still works after the subscription exhausts its prefetch credit.

Delivery tags are scoped to a channel. Closing the channel requeues its
unsettled messages. On [graceful connection close](../adr/0121-basic-connection-close.md),
the broker waits for all channels' requeues to commit before sending
`connection.close-ok`. On transport loss the broker attempts immediate
cleanup. The dispatch lease allows takeover after 60 seconds without
renewal.

[Consumer deadlines](../adr/0036-consumer-timeouts.md) default to 45 seconds.
Set `--consumer-timeout-ms` on the broker or declare a queue with
`x-consumer-timeout` to override it. Both accept 1 through 4294967295 ms.
Push consumers that negotiated cancellation notifications receive
`basic.cancel` on timeout. A timed-out pull or a peer without cancellation
support receives channel error 406. A fully transferred AMQP 1.0 delivery
receives a settled Released disposition. The broker counts timeout as a
failed attempt and applies the queue's delivery limit.

### Push subscriptions

The loopback PostgreSQL listener supports `basic.consume`, `basic.cancel`,
`basic.recover` with requeue enabled, and count-based `basic.qos`. Each new
consumer inherits its channel's per-consumer prefetch setting. Global prefetch limits outstanding push
deliveries across the channel. Pull deliveries share delivery tags and
settlement with push deliveries, but do not use prefetch credit.

The listener rotates through a startup-sized consumer pool and checks
idle queues at 100 ms intervals. A [local default exchange commit](../adr/0078-consumer-publish-hint.md)
can wake idle Basic consumers on the matching queue before the next poll.
Empty probes leave dispatch state unchanged.
PostgreSQL tracks subscriptions across processes with renewable 60-second
leases. Exclusive consumers are enforced across instances. Auto-delete
queues survive until their last push consumer leaves. Cancellation and
channel cleanup delete them transactionally. After a broker crash, the
surviving brokers clean up expired registrations in batches of up to 64.
A queue used only with `basic.get` never enters this lifecycle.

[Consumer priorities](../adr/0030-consumer-priorities.md) support integer
`x-priority` on Basic.Consume and the AMQP 1.0 `rabbitmq:priority` Attach
property. Higher values win among ready consumers, with zero as the
default. Equal priorities rotate in committed claim order. An active
dispatch lease limits selection to its owner until release or expiry.
The tests cover prefetch exhaustion, cancellation, mixed-protocol
credit, stalled registrations and ordering across two brokers.

[Single active consumer](../adr/0031-single-active-consumer.md) queues
accept `x-single-active-consumer=true` on declaration. The oldest live
subscriber retains its place while waiting for credit. Standbys take
over in registration order after cancellation, cleanup or lease expiry.
Consumer priority does not preempt the active subscriber. These queues
reject exclusive consumers.

AMQP 1.0 receivers on quorum queues get a [link Flow](../adr/0099-quorum-activity.md)
with the boolean property `rabbitmq:active` after first granting credit.
Standbys receive false and then true on promotion, even with no remaining
credit. On quorum queues without a single active consumer every receiver
gets true. Classic queues omit the property.

AMQP 0-9-1 clients can pause and resume pushed deliveries with Channel.Flow.
A paused channel continues processing acknowledgments and publishing.
Subscription probes continue to renew registrations and detect deletion.
The pause applies to both manual and automatic acknowledgment consumers.
It does not pause Basic.Get or change credit on other channels.

The queue suite checks cancellation, tag reuse, channel recovery, multiple
consumers, large auto-ack deliveries and deferred claim failures.

Before deploying a listener, run its normal command with
[`--memory-plan`](../adr/0162-pool-accounting.md) to print the requested
pool bytes as JSON. This dry run needs no database environment and opens
no sockets. Use the same binary and flags that will serve connections.

```sh
amqp-sql serve --postgres --accounts --max-connections 128 --db-connections 4 --memory-plan
```

The dry run also prints estimated startup bytes to stderr without checking
the local cgroup. The startup log includes both totals. `--max-pool-bytes`
applies only to pools. The [startup estimate](../adr/0164-cgroup-memory.md)
adds 32 MiB and 272 KiB per socket. Count the configured maximum connections
plus 131 for AMQP, the configured database connections when using PostgreSQL,
and 35 when metrics are enabled. These allowances include pending accepts.

Before binding, the listener checks the smallest visible cgroup v2
`memory.max` up to the root at `/sys/fs/cgroup` or `/sys/fs/cgroup/unified`.
Missing controller files and unlimited values leave ancestor limits in
effect. An unreadable unified hierarchy prevents startup. There is no
cgroup v1 check. The CLI disables transparent huge pages for serving.

Budget all listeners and other processes together. The check ignores
current usage and limits above the visible root. Leave room for variation
in stack, allocator and kernel costs. Startup touches large buffers
immediately and the estimate cannot guarantee runtime memory availability.

To exercise the check, supply a delegated v2 directory with memory enabled
in `cgroup.subtree_control` and permission to move child processes. The test
moves only spawned brokers and removes its temporary groups on exit.

```sh
python3 conformance/cgroup_memory.py target/debug/amqp-sql /path/to/delegated-parent -v
```

The [message size](../adr/0068-message-size-and-header-limits.md) includes
the Basic property block. The default is 1 MiB per slot, with 1,024 shared
slots reserved at startup. Set `--max-message-size` in bytes (up to 16 MiB)
and `--message-buffers` (up to 1,024) together. The CLI limits their product
to 1 GiB. For example, `--max-message-size 16777216 --message-buffers 64`
keeps the default arena size and allows larger messages. PostgreSQL
connection buffers also grow with the configured message size.

Set [the frame capacity](../adr/0161-frame-capacity.md) with
`--frame-max BYTES` (4096 to 1048576, default 131072). The CLI reserves
one frame per connection slot, up to 128 MiB total. For example,
`--frame-max 262144 --max-connections 512` keeps the default pool size.
AMQP 1.0 advertises the configured receive limit independently of the
peer's offer. Include the frame header and performative when sizing a
Transfer. Split larger messages across frames within the session window.

Basic delivery bodies are split to fit the consumer's negotiated frame
size. A single outgoing content header can exceed it, up to the broker's
configured frame buffer. Clients that enforce the negotiated size on
headers should accept the server's offered frame size.

The listener currently keeps one database request in flight per AMQP
connection. The schema initially provisions two message partitions of
65,536 sequence numbers each. Run `amqp-sql migrate` before starting the broker
against an older schema. The broker requires schema version 76.
At roughly 250 ms intervals each broker tries to use an idle session to prepare
one range ahead of the sequence or check one older range for reclamation.
Unread messages and outstanding deliveries pin their range. The scan
continues past those ranges and revisits them on subsequent passes.
Conflicting parent locks cause an immediate skip and a one-second retry
delay. If publishing exhausts prepared space during contention, inserts
fail until maintenance catches up.

## Monitoring and shutdown

Before opening a listener, the broker [checks file descriptor capacity](../adr/0163-descriptor-capacity.md).
Allow read access to `/proc/self/fd` and set the service's hard
`RLIMIT_NOFILE` high enough for all inherited files plus the following
descriptors per CLI process.

| Use | Descriptors |
|---|---:|
| AMQP clients | `--max-connections` |
| PostgreSQL when enabled | `--db-connections` |
| AMQP listener, epoll and signalfd | 3 |
| HTTP listener, epoll and HTTP clients when enabled | 18 |
| Service notification socket when enabled | 1 |
| Reserve | 8 |

With standard streams only, default connection limits, PostgreSQL and
metrics, the requirement is 1,072 without service notifications. The broker raises a lower soft limit
up to the required count and prints the count in the listening line.
A hard limit below the requirement prevents startup. The memory dry run
does not inspect or change descriptor limits.

A stop during the PostgreSQL handshake cancels startup. After startup,
SIGINT and SIGTERM initiate draining. SIGHUP preserves connections.
Reload TLS certificates at the proxy.

`amqp-sql serve` exposes read-only `/metrics`, `/health/live` and
`/health/ready` on `127.0.0.1:15692`. Keep the plaintext monitoring port
private. Use `--metrics off` to disable it or `--metrics 127.0.0.1:0` to
choose a free port, which is printed on the startup line. Readiness
requires PostgreSQL. `--max-connections` sizes the AMQP connection pool
from 1 to the development default of 1,024.
`--shutdown-delay-ms` controls how long the broker continues accepting
after SIGTERM or SIGINT. See [ADR 0040](../adr/0040-observability-and-drain.md).

Run `serve` under a dedicated non-root account. The CLI rejects root or
mismatched real, effective and saved user IDs. It clears capabilities,
sets `no_new_privs` and applies [Landlock restrictions](../adr/0167-process-restrictions.md)
before starting workers. Inspect the Landlock startup line for kernel
support. Use dedicated, stable directories for the PostgreSQL and
notification sockets. With ABI 9 or later, pathname socket grants cover
those directories and their descendants. Replacing a socket is supported.
Replacing its directory requires a broker restart.

The [systemd system unit](../deploy/amqp-sql.service) assumes a binary at
`/usr/local/bin/amqp-sql`, user and group `amqp-sql`, local PostgreSQL peer
authentication at `/run/postgresql` and database `amqp_sql`. Prepare the
database, migrations and grants separately. Check the memory plan and
adapt the unit to the deployment before enabling it. The sample serves
account logins on IPv4 loopback. Private temporary directories isolate
the service from PostgreSQL sockets in a host's `/tmp`.

For [systemd supervision](../adr/0165-service-watchdog.md), configure
`Type=notify` and optionally `WatchdogSec=10s` in the service. The CLI
uses the supervisor's `NOTIFY_SOCKET` for startup and shutdown. A successful
startup announces that the serving loop is running. Use `/health/ready`
for traffic admission. The watchdog requires progress from the AMQP loop
and any HTTP and password workers, including while PostgreSQL is offline.
Choose a timeout above the longest expected worker turn under load.
The minimum supported timeout is 200 ms.

If `amqp_sql_notification_errors_total` increases, check that the supervisor
socket still exists and its reader is keeping up. The broker continues
serving on send errors after startup. The supervisor may restart it if
pings cannot get through.

The CLI sends [operational notices](../adr/0168-bounded-logging.md)
to stderr. Watch `amqp_sql_logs_dropped_total` for a stalled reader,
a closed pipe or queue pressure. The broker can serve even if its startup
lines are lost. Use systemd notifications or a health probe for supervision.
Runtime notices aggregate authentication failures, connection refusals,
database errors and publisher pressure across peers at most once per
second per category. Use the individual metrics for event counts.

Watch `amqp_sql_dead_letters_pending` and
`amqp_sql_dead_letter_oldest_age_seconds` for [forwarding backlogs](../adr/0120-dead-letter-metrics.md).
Both describe the listener's virtual host. Retries preserve the original
death time. An empty backlog reports zero for both gauges. A background
task refreshes the sample about every five seconds.

[Durable receiver gauges](../adr/0159-parked-delivery-metrics.md) share
that sample. `amqp_sql_durable_sources` counts saved receiver configurations,
including streams. When a durable work receiver disconnects, its reserved
messages move from leased to `amqp_sql_messages_parked`. Their body lengths
contribute to `amqp_sql_messages_parked_bytes`. Even a small body can keep
a whole log partition in use. Reattach and settle outstanding deliveries,
or close the link with a closing Detach to release the claims. If another
listener admits more sources than this listener's consumer limit, all
three gauges disappear until the complete sample fits again.

If a client is permanently gone, use the [receiver administration commands](../adr/0160-receiver-administration.md)
with the administrator's PostgreSQL settings. Run `amqp-sql list-receivers /`
for the root host. Pass both hex strings from `next` after the host for
the next page of up to 32 receivers. A null cursor ends the listing.
Identify the receiver by queue, account and hex-encoded container and
link names. Check the parked count and body bytes before removing it.

Only `offline` entries can be removed. A `registered` receiver may still
be suspended. Allow the broker to finish cleanup for `recovering` entries.
Investigate `inconsistent` claims before taking any action.
Run `amqp-sql forget-receiver VHOST OWNER TOKEN` with the exact decimal
strings from the selected row. This permanently deletes the configuration,
returns parked work for redelivery and discards any stream checkpoint
and pending offsets. Retained stream records remain available. On failure,
list again to check the outcome and current ownership before acting.

The local suites use ephemeral ports. Run the operational tests against
the same disposable PostgreSQL cluster as the queue tests. They temporarily
disable new connections to a test database and terminate its broker sessions.

```sh
python3 conformance/pika_connection.py target/debug/amqp-sql -v -k test_observe
python3 conformance/postgres_queues.py target/debug/amqp-sql -v -k test_observe
```

With `promtool` on PATH the Pika test also lints a live scrape.

## Handshake limits

Both AMQP protocols share a pre-open budget and authentication rate
limits. The options below apply to one broker process. Clients behind
the same proxy or NAT share their observed source IP. Handshake limits
left at their defaults shrink to fit a smaller `--max-connections` or
`--max-handshakes`. For small connection pools, set both lower than the
pool size to leave headroom. Conflicting explicit values are rejected.

| CLI option | Default | Unit |
|---|---:|---|
| `--max-handshakes` | 128 | concurrent sockets before Open |
| `--max-handshakes-per-ip` | 32 | concurrent sockets before Open per source |
| `--accept-rate` | 1000 | TCP accepts per second |
| `--sasl-rate` | 125 | SASL checks per second |
| `--sasl-rate-per-ip` | 8 | SASL checks per second per source |

Run `python3 conformance/proton_connection.py target/debug/amqp-sql -v -k test_admission`
to check listener pacing, recovery, isolation, cross-protocol accounting
and CLI validation. [ADR 0041](../adr/0041-handshake-admission.md)
describes the burst sizes and the bounded source table.

## Local database accounts

With the PostgreSQL environment configured for the schema owner and a
local Unix socket, provision an account and grant access explicitly.
The password file should contain one private UTF-8 line of 1–255 bytes.

```sh
amqp-sql migrate
amqp-sql set-password app < /run/secrets/amqp_password
amqp-sql grant-root app
amqp-sql serve --postgres --accounts --listen 127.0.0.1:5672
```

`grant-root` allows all resources on the / vhost and preserves any
existing topic restrictions.
Use `set-password` again to rotate credentials. `revoke-root app`
disables subsequent logins on `/` and `delete-user app` removes the record
and its grants. Account TCP listeners require loopback because SASL PLAIN
lacks transport encryption. Account mode excludes `--test-mode`.
See [ADR 0042](../adr/0042-database-accounts.md).

For encrypted AMQP 0-9-1 and 1.0, use `--tls-proxy UID:/absolute/socket`
in place of `--listen`. Follow the [directory permissions and service setup](../adr/0129-tls-proxy.md)
and use the [HAProxy sample](../deploy/haproxy.cfg). With HAProxy 3.4 and
OpenSSL on PATH, run `python3 conformance/tls_proxy.py target/debug/amqp-sql -v`
in the PostgreSQL queue test environment. CI exercises the Unix socket
boundary independently of the external TLS service.

For SASL EXTERNAL use `--mtls-proxy UID:/absolute/socket` with the
[mutual TLS profile](../deploy/haproxy-mtls.cfg). Follow the
[certificate mapping and revocation procedure](../adr/0130-certificate-authentication.md).
This listener accepts only verified, explicitly mapped client certificates.

After migrating to schema 76, rotation, permission changes, revocation and deletion
disconnect existing sessions on both protocols across broker instances.
Each broker aims to check every session once per second. Access expires
five seconds after the last successful check started, even if PostgreSQL
is unavailable. Operations already submitted may still commit. Reconnect
with current credentials and a valid grant after access is restored.
See [ADR 0043](../adr/0043-active-grant-revocation.md).

To replace full access with resource permissions, pass the configure,
write and read expressions in that order. This example lets an application
consume from existing jobs queues and publish to the results exchange.

```sh
amqp-sql set-permissions app '' '^results$' '^jobs\.[a-z]+$'
```

Empty expressions deny access. Use `.*` to allow every name and anchors
to restrict matches to a complete name. Use `^amq\.default$` for the
unnamed 0-9-1 exchange. AMQP 1.0 queue targets use the decoded queue
name. A grant with all three expressions empty still permits login.
Use `revoke-root` to remove access to `/`. See
[ADR 0044](../adr/0044-resource-permissions.md) for operation checks
and pattern limits.

To restrict the keys an application can publish to the results exchange,
add a write expression followed by a read expression. Here the empty
read expression denies binding and unbinding on that source exchange.

```sh
amqp-sql set-topic-permissions app results '^public\.[a-z]+$' ''
amqp-sql show-permissions app
```

The inspection command prints JSON with the configured source patterns.
The rule applies to the exact exchange name even if it is recreated.
Every key must pass, including CC, BCC and AMQP 1.0 x-cc. Use
`amqp-sql clear-topic-permissions app results` to remove this rule.
A grant supports up to 16 rules within a 16 KiB compiled snapshot.
See [ADR 0045](../adr/0045-topic-permissions.md).

### Account tags and inspection

Tags are labels for administrators. Even an `administrator` tag grants
no AMQP access. Replace an account's tags, inspect them, or clear them
by passing just the username.

```sh
amqp-sql set-user-tags app monitoring operations
amqp-sql show-user app
amqp-sql list-users
amqp-sql set-user-tags app
```

Supply up to 32 tags of 1–64 UTF-8 bytes each. The CLI sorts tags and
removes duplicates. `list-users` returns JSON with up to 64 entries in
`users`. If `next` is a string, pass its exact value as the argument
to `list-users` for the following page. A null cursor marks the end.
See [ADR 0046](../adr/0046-user-tags.md).

Run the account suite against a disposable PostgreSQL cluster with
`python3 conformance/postgres_queues.py target/debug/amqp-sql -v -k test_account`.

### Named virtual hosts

Run `amqp-sql migrate` before starting the listeners. With the account
above, create a second host on the same database and give it separate
AMQP and metrics ports.

```sh
amqp-sql add-vhost blue
amqp-sql list-vhosts
amqp-sql grant-vhost app blue
amqp-sql set-permissions --vhost blue app '^work$' '.*' '.*'
amqp-sql set-topic-permissions --vhost blue app events '^tasks\.' '.*'
amqp-sql show-permissions --vhost blue app
amqp-sql serve --postgres --accounts --vhost blue --listen 127.0.0.1:5673 --metrics 127.0.0.1:15693
```

Connect to port 5673 with AMQP 0-9-1 virtual host `blue` or AMQP 1.0
Open hostname `vhost:blue`. Account listeners require loopback. Each
process serves one host. The default is `/`. The database supports up
to 16 hosts including `/`. Names are 1–255 UTF-8 bytes without control
characters. Repeating `add-vhost` preserves existing resources.

Use `clear-topic-permissions --vhost blue app events` to remove that topic
restriction or `revoke-vhost app blue` to revoke the grant and disconnect
affected sessions. Password changes apply to all hosts. See
[ADR 0047](../adr/0047-virtual-hosts.md) for shared resources and limits.
Run the isolation tests with
`python3 conformance/postgres_queues.py target/debug/amqp-sql -v -k test_vhost`.

Use `amqp-sql set-vhost-max-queues blue 100` to cap the number of queues
shared by all listeners for `blue`. Inspect the count and configured cap
with `amqp-sql show-vhost blue`. A limit of zero blocks new queues.
Lowering the limit keeps existing queues and their messages. Replace
the count with `off` to clear the override. Each listener still enforces
its configured capacity. The queue, ready and leased metrics describe
its host. PostgreSQL transaction age and dead tuples are database-wide.

### Shared connection limits

Stop older listeners and run `amqp-sql migrate` before using schema 76.
The following commands allow eight simultaneous logins for the account
across all hosts and 100 for the host across all accounts.

```sh
amqp-sql set-user-max-connections app 8
amqp-sql set-vhost-max-connections blue 100
amqp-sql show-user-limits app
amqp-sql show-vhost-limits blue
```

A limit of zero blocks new logins. Use `off` in place of a number to
clear that limit. Lowering the limit keeps established connections open.
The JSON fields `connections` and `max_connections` give the reserved
count and configured cap. Reservations start at SASL success and include
connections still opening their virtual host. Normal close releases a
slot immediately. After a crash, an account listener reclaims expired
reservations in batches once the ten-second lease runs out. The
`--max-connections` flag remains the per-process socket pool size.
See [ADR 0048](../adr/0048-connection-limits.md).

### Shared channel limits

Stop older listeners and run `amqp-sql migrate` before using schema 76.
Set an account allowance across all hosts and a host allowance across
all accounts. Both limits span broker processes using the same database.

```sh
amqp-sql set-user-max-channels app 16
amqp-sql show-user-channels app
amqp-sql set-vhost-max-channels blue 100
amqp-sql show-vhost-channels blue
```

The JSON fields `channels` and `max_channels` report the current count
and configured cap. Each AMQP 0-9-1 channel and AMQP 1.0 session counts
once against both limits on account listeners. When either limit is full,
the client receives Channel.Close 506 or an End carrying
`amqp:resource-limit-exceeded`. Existing channels continue to work.
Zero prevents new opens. Use `off` to remove either cap. Crash
recovery releases the dead connection's channels with its lease.
See [ADR 0049](../adr/0049-channel-limits.md) and
[ADR 0128](../adr/0128-vhost-channel-limits.md). Run the live quota tests
with `python3 conformance/postgres_queues.py target/debug/amqp-sql -v -k test_channel_limit`.

### Offline topology, permission and policy transfer

Use a migrated database and the same PostgreSQL environment as the other
administrative commands. Run imports while brokers are stopped. Inspect
new policies before applying them to existing data. For example, a lower
drop-head length limit can immediately evict messages.

```sh
PGDATABASE=source amqp-sql export-definitions > topology.json &&
PGDATABASE=target amqp-sql import-definitions < topology.json
```

The document uses RabbitMQ multi-vhost JSON. It carries vhost names and limits, user
exchanges, named shared classic, quorum and stream queues, queue and exchange
bindings, and regular and operator policies scoped to queues, exchanges or streams.
Import merges declarations and leaves unrelated objects in place. A conflict,
missing endpoint or duplicate JSON key rolls back the transaction. If the
CLI cannot confirm commit, inspect the target before retrying.

Vhost limits can appear in the vhost's `limits` object or in a runtime
parameter with component `vhost-limits` and name `limits`. Supported limits
are `max-connections`, `max-queues` and the amqp-sql extension
`max-channels`. Zero blocks new admissions.
Omitted limits and -1 leave existing caps intact. Different finite values
for the same cap cause a conflict. Limits apply before queue creation.

Review `permissions` and `topic_permissions` before importing. A grant
applies to the account with the same name on the destination. Provision
those accounts separately with `set-password`. The importer can create a
grant for an existing account, including one previously denied vhost access.
An unknown user, a topic rule without a vhost grant or a conflicting
expression aborts the transaction. Existing restrictions absent from the
document remain in force. Expressions use the broker's
[resource](../adr/0044-resource-permissions.md) and
[topic](../adr/0045-topic-permissions.md) syntax and limits.

The transfer omits messages, built-in exchanges, generated,
exclusive and dynamic queues, user records and credentials. Remove
unsupported nonempty sections from third-party exports before importing.
Use UTF-8 argument strings and routing keys and finite numeric values. Keep
the optional `amqp_sql_arguments` field alongside its corresponding JSON
arguments to preserve exact AMQP types. See [ADR 0112](../adr/0112-topology-definitions.md).

Input and output are limited to 8 MiB, 32,768 records and ten seconds per
stream. PostgreSQL lock and statement deadlines apply even within those limits.

### Queue policies

Stop older listeners and run `amqp-sql migrate` to install schema 76.
The following example limits queues whose names start with `orders.`
in the root virtual host. The last two commands remove the policies.

```sh
amqp-sql set-policy / orders '^orders[.]' 10 1000 reject-publish --max-length-bytes 1048576
amqp-sql set-operator-policy / ceiling '.*' 0 500 - --consumer-timeout 60000
amqp-sql list-policies /
amqp-sql list-operator-policies /
amqp-sql clear-operator-policy / ceiling
amqp-sql clear-policy / orders
```

The arguments after the host and name are the regex, signed priority,
maximum ready count and overflow mode. Use `-` for an unspecified value
in either of the last two positions. Specify at least one setting,
including any optional policy fields. Each class
uses the highest priority matching rule, breaking ties by ascending name.
The smallest supplied length wins. An operator overflow mode overrides
a client setting, which in turn overrides an ordinary policy.

The optional `--max-length-bytes` limits ready message bodies. It
excludes leased deliveries and properties. The smallest byte limit
wins, including zero. When enabling it on an upgraded queue without
a counter, first reduce the backlog to at most 65,536 ready messages.
See [ADR 0059](../adr/0059-queue-byte-policies.md).

For a timer-only rule, use
`amqp-sql set-policy / temporary '^tmp[.]' 5 - - --expires 300000`.
The optional `--expires` and `--consumer-timeout` values are positive
milliseconds. The shortest specified duration wins for each timer.
Expiry excludes queues with registered consumers. Shortening a running
expiry preserves time already spent idle and can make a queue eligible
for deletion immediately. New delivery timeouts apply to future claims.
Replacing a rule clears any omitted options. See
[ADR 0058](../adr/0058-queue-policy-timers.md).

To send orders to an existing queue named `failed` after two failed
returns, use the default exchange and an explicit routing key.

```sh
amqp-sql set-policy / retries '^orders[.]' 20 - - --delivery-limit 2 \
  --dead-letter-exchange '' --dead-letter-routing-key failed
```

The next failure after the allowed returns triggers dead-lettering.
Voluntary releases do not use the budget. The smallest finite limit
wins. Use `-1` for unlimited tracking when no finite limit applies.
An operator route overrides the declared route, which overrides the
ordinary policy route. Omitting the key preserves the original message
key. Pending dead letters retain the route selected when staged even
if the policy is later cleared. See [ADR 0060](../adr/0060-retry-policies.md).
Combine all desired settings in one winning rule per class.

**Changing a policy can discard ready messages immediately.** The
`drop-head` mode trims existing queues. A change requiring more than
256 evictions on a queue rolls back. The `reject-publish` mode preserves
the backlog and refuses new admissions above the limit. See
[ADR 0056](../adr/0056-queue-policies.md) for scope and limits.

Run `python3 conformance/policy_matcher.py target/debug/amqp-sql -v`
with the storage suite prerequisites for differential fuzzing and
timings of the PostgreSQL matcher.

### Alternate exchange policies

The following example sends unmatched messages from named exchanges
starting with `events.` to `unrouted`. The operator rule overrides a
client-specified alternate on `events.audit` until cleared.

```sh
amqp-sql set-exchange-policy / fallback '^events[.]' 10 unrouted
amqp-sql set-operator-exchange-policy / audit '^events[.]audit$' 0 audit-sink
amqp-sql list-exchange-policies /
amqp-sql list-operator-exchange-policies /
amqp-sql clear-operator-exchange-policy / audit
amqp-sql clear-exchange-policy / fallback
```

Declare targets and bind their queues over AMQP. A missing target ends
that routing branch. Changes apply to existing and future exchanges in
the selected virtual host. The highest priority match wins within each
class, with ties resolved by ascending policy name. See
[ADR 0057](../adr/0057-exchange-policies.md) for permissions and limits.
