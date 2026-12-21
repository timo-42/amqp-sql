# AGENTS.md

Guidance for coding agents working in this repository.

## Project

A Rust library and CLI (Linux only) implementing a full AMQP 0-9-1 and AMQP 1.0 broker that
persists exchanges, queues, bindings and messages in PostgreSQL. An in-memory
SQLite backend exists for tests only and is exempt from the hard rules below.
AMQP is the only external interface, apart from a read-only `/metrics` and
health listener ([ADR 0014](adr/0014-observability-metrics-endpoint-no-traces.md)). See [ADR 0001](adr/0001-amqp-broker-backed-by-sql.md).

## Hard rules

- **No heap allocation after startup.** All memory comes from pools
  allocated at startup and sized by configuration. Runtime paths must not use
  growable collections, heap strings, boxed or reference-counted objects,
  string formatting or allocating dependencies. See [ADR 0002](adr/0002-static-memory-allocation.md).
- **Acknowledge only what the database has committed.** Any protocol reply
  that promises durability is sent only after the database transaction
  behind it has committed, regardless of internal queues or buffers. See
  [ADR 0003](adr/0003-acknowledge-only-committed-state.md).
- **Upstream test suites define conformance.** Every protocol is covered by
  several upstream suites in CI. Excluding a test needs an entry with a
  reason in the exclusion list. See
  [ADR 0004](adr/0004-upstream-conformance-tests.md).
- **Hot-path crates are `#![no_std]` without `alloc`.** Only the thin I/O
  runtime and the CLI use `std`. Stable toolchain only, no panics on the hot
  path, `unsafe` only in pool/syscall crates with `SAFETY:` comments. See
  [ADR 0005](adr/0005-rust-on-linux.md).
- **Nothing waits or loops without a bound.** Every state that waits on a
  peer, client or the database has an armed deadline; every loop, retry and
  graph walk has a configured limit; no recursion. See
  [ADR 0006](adr/0006-bound-every-wait-and-loop.md).
- **Overload becomes fair backpressure.** Acks keep flowing while publishers
  are blocked, one client or vhost cannot starve others, rejection is O(1),
  and the broker recovers without a restart. See
  [ADR 0007](adr/0007-overload-backpressure-and-fairness.md).
- **Errors close the smallest scope; broken invariants abort.** No swallowed
  errors, assertions stay on in release, all state lives in PostgreSQL
  (crash-only). See [ADR 0008](adr/0008-contain-failures-crash-only.md).
- **All input is untrusted**: client bytes, configuration and database rows
  are validated against limits; decoders are total and fuzzed. See
  [ADR 0009](adr/0009-untrusted-input.md).
- **Keep PostgreSQL healthy**: reclaim space by partition truncate/drop, no
  long transactions, NOTIFY is only a hint, resolve unknown commit outcomes,
  check durability settings. See
  [ADR 0010](adr/0010-postgresql-usage-invariants.md).
- **Monotonic time for decisions, no counter overflow.** See
  [ADR 0011](adr/0011-time-and-counters.md).
- **Every invariant has a test, simulation property or proof**, and the core
  stays sans-I/O and deterministic. See
  [ADR 0012](adr/0012-verification-simulation-and-fuzzing.md).
- **Built to be property-tested, fuzzed and measured.** Each new decoder,
  data structure, state machine or matcher ships with its property tests,
  fuzz target and benchmark in the same change; instruction counts and cost
  budgets must not regress. See
  [ADR 0015](adr/0015-built-for-property-fuzz-and-performance-testing.md).

## Layout and commands

| Path | Contents |
|---|---|
| `crates/pool` | fixed-capacity slabs over caller-provided memory (`no_std`, no `alloc`) |
| `crates/core` | broker core: limits, model, routing (`no_std`, no `alloc`) |
| `crates/protocol` | AMQP 0-9-1 / 1.0 detection and codecs (`no_std`, no `alloc`) |
| `crates/runtime` | thin `std` I/O layer: startup allocation, allocator guard, listener |
| `crates/cli` | the `amqp-sql` binary |
| `crates/*/tests/`, `crates/*/benches/` | property/model tests (`proptest`) and instruction-count benchmarks (`gungraun`) (ADR 0015) |
| `fuzz/` | cargo-fuzz targets (nightly, outside the workspace) (ADR 0015) |
| `conformance/` | upstream conformance suites, metric and baseline (ADR 0004) |

```sh
cargo fmt --all && cargo clippy --workspace --all-targets && cargo test --workspace
./scripts/check-no-alloc.sh                 # hot-path crates stay no_std without alloc
cargo run -p amqp-sql -- serve --listen '[::]:5672'
./scripts/fuzz.sh 60                        # every fuzz target, 60 s each (nightly + cargo-fuzz)
./scripts/bench-compare.sh origin/main      # instruction counts vs main (Linux + valgrind + gungraun-runner)
```

New hot-path crates must be added to `scripts/check-no-alloc.sh`. Startup-only
allocation in `std` crates needs `#[allow(clippy::disallowed_types)]` (or
`_macros`/`_methods`) with a comment saying why it runs before startup completes.

## Architecture Decision Records

Read the relevant ADR before changing the area it covers. New decisions get a
new numbered file in `adr/` and a row in this table.

| ADR | When to read |
|---|---|
| [0001 – AMQP broker backed by PostgreSQL](adr/0001-amqp-broker-backed-by-sql.md) | Before any work on project scope, component layout (library + CLI), the AMQP 0-9-1 or 1.0 protocol implementations, cross-protocol message mapping, broker features (DLX, TTL, limits, priorities, streams, vhosts, permissions, policies), the storage backends or the tech stack. |
| [0002 – Allocate all memory at startup, no heap allocation afterwards](adr/0002-static-memory-allocation.md) | Before writing or reviewing any code that runs after startup, adding a dependency, adding a configurable limit, or touching buffers, pools, the event loop, the database clients, TLS or logging. |
| [0003 – Acknowledge only what the database has committed](adr/0003-acknowledge-only-committed-state.md) | Before touching publisher confirms, transactions (0-9-1 `tx`, 1.0 coordinator), dispositions/acks, topology declares, delivery of messages to consumers, batching/group commit, or database durability settings. |
| [0004 – Prove conformance with multiple upstream test suites](adr/0004-upstream-conformance-tests.md) | Before adding, changing or excluding tests, touching CI, claiming a protocol feature works, or changing behaviour that clients observe. |
| [0005 – Implement in Rust, Linux only](adr/0005-rust-on-linux.md) | Before creating or restructuring crates, adding a dependency, using `unsafe`, choosing the toolchain or lints, touching the event loop or TLS, or using platform-specific APIs. |
| [0006 – Every wait has a deadline, every loop has a bound](adr/0006-bound-every-wait-and-loop.md) | Before writing code that waits on a socket, client, timer or the database; adding a timeout, retry, loop or graph walk; touching connection states, heartbeats, `consumer_timeout`, TCP options or DDL. |
| [0007 – Overload degrades into backpressure, fairly and cheaply](adr/0007-overload-backpressure-and-fairness.md) | Before touching flow control (`connection.blocked`, `channel.flow`, 1.0 credit), the frame reader, event-loop scheduling, group commit batching, connection acceptance, per-vhost limits, `basic.get`, or recovery after outages. |
| [0008 – Contain failures to their scope; crash only on broken invariants](adr/0008-contain-failures-crash-only.md) | Before writing error handling, assertions or arithmetic on the hot path; choosing a close code; touching startup recovery, leases between instances, shutdown or stored-message checksums. |
| [0009 – All input is untrusted: wire, configuration and database](adr/0009-untrusted-input.md) | Before writing or changing any decoder, field-table or 1.0 type parsing, SASL, configuration loading, loading rows from the database, pattern matching (topics, permissions, policies), or routing across exchange/DLX graphs. |
| [0010 – Use PostgreSQL so it stays healthy for years](adr/0010-postgresql-usage-invariants.md) | Before changing the schema, storage layout, dequeue queries, LISTEN/NOTIFY, transactions, the PostgreSQL client or its session settings, failover handling, migrations or database monitoring. |
| [0011 – Monotonic time for decisions, counters that cannot overflow](adr/0011-time-and-counters.md) | Before reading a clock, implementing TTL/expiry/leases/timeouts, or adding a counter, sequence number, delivery tag, id or generation. |
| [0012 – Prove the invariants with simulation, fault injection and fuzzing](adr/0012-verification-simulation-and-fuzzing.md) | Before structuring core crates (sans-I/O), adding I/O or time to the core, writing tests, fuzz targets or proofs, or moving an ADR with invariants to Accepted. |
| [0013 – Operate safely on Linux: startup checks, shutdown, health, logs, hardening](adr/0013-operations-and-linux-runtime.md) | Before touching startup checks, signals, the epoll loop or socket options, `accept`, shutdown/draining, schema compatibility across versions, health/watchdog, logging, metrics, TLS certificate handling or process privileges. |
| [0014 – Observability: read-only `/metrics` endpoint; trace context propagated, not emitted](adr/0014-observability-metrics-endpoint-no-traces.md) | Before adding or renaming a metric, touching the observability listener or health endpoints, handling `traceparent`/`tracestate` or other message headers across protocols, or adding any tracing or telemetry export. |
| [0015 – Every component is built to be property-tested, fuzzed and measured](adr/0015-built-for-property-fuzz-and-performance-testing.md) | Before adding any decoder, encoder, data structure, state machine or matcher; touching tests, benchmarks, fuzz targets or their CI jobs; or changing code on a hot path whose performance is measured. |
| [0016 – Queue lifetime and subscription ownership](adr/0016-queue-lifecycle.md) | Before changing purge, deletion, consumer registration leases, late settlement or cancellation notification. |
| [0017 – Exchange bindings and atomic graph delivery](adr/0017-exchange-routing.md) | Before changing exchange bindings, graph traversal, topology revision checks or the exchange binding capability. |
| [0018 – Headers exchange predicates](adr/0018-headers-exchanges.md) | Before changing field-table matching, binding argument identity, header indexing or snapshot size limits. |
| [0019 – AMQP 1.0 connection and session negotiation](adr/0019-amqp10-transport.md) | Before changing 1.0 SASL, framing, metadata, session mapping or idle deadlines. |
| [0020 – AMQP 1.0 queue publishers](adr/0020-amqp10-publishing.md) | Before changing 1.0 queue addresses, link allocation, credit, transfer mapping or publisher settlement. |
| [0021 – AMQP 1.0 queue consumers](adr/0021-amqp10-consumers.md) | Before changing 1.0 queue sources, outbound credit and framing, Basic property conversion or receiver settlement. |
| [0022 – Cross-protocol message properties](adr/0022-message-properties.md) | Before changing section mapping, header types, trace propagation or converted property budgets. |
| [0023 – AMQP 1.0 named exchange targets](adr/0023-amqp10-exchanges.md) | Before changing target resolution, subject routing, exchange identity checks or exchange delivery settlement. |
| [0024 – Settlement on AMQP 1.0 queue sources](adr/0024-amqp10-settlement.md) | Before changing pre-settled queue delivery, receiver settlement negotiation or disposition ordering. |
| [0025 – Queue length limits and publisher rejection](adr/0025-queue-length.md) | Before changing queue arguments, ready byte accounting, overflow, admission or partial publisher rejection. |
| [0026 – Message expiry](adr/0026-message-expiry.md) | Before changing message TTL, queue head deadlines, expired message cleanup or lifetime conversion across protocols. |
| [0027 – Expiry of unused queues](adr/0027-queue-expiry.md) | Before changing queue idle deadlines, renewal on access or expiry during subscription cleanup. |
| [0028 – Absolute message expiry](adr/0028-absolute-expiry.md) | Before changing absolute expiry timestamps, effective queue deadlines or conversion between absolute and relative lifetimes. |
| [0029 – Sender-selected distribution](adr/0029-sender-selected-distribution.md) | Before changing CC, BCC, x-cc, routing key arrays or multi-key graph matching. |
| [0030 – Consumer priorities](adr/0030-consumer-priorities.md) | Before changing consumer priority decoding, registration readiness or round-robin claim selection. |
| [0031 – Single active consumer](adr/0031-single-active-consumer.md) | Before changing single active queue arguments, registration order or standby promotion. |
| [0032 – Alternate exchanges](adr/0032-alternate-exchanges.md) | Before changing fallback declaration, graph selection or missing-target revision checks. |
| [0033 – Priority queues](adr/0033-priority-queues.md) | Before changing message priority mapping, per-level cursors, delivery cycles or priority range reclamation. |
| [0034 – Delivery limits](adr/0034-delivery-limits.md) | Before changing poison message accounting, failure classification or retry headers. |
| [0035 – Dead-letter exchanges](adr/0035-dead-letter-exchanges.md) | Before changing dead-letter routing, history, retries or partition pins. |
| [0036 – Consumer acknowledgment deadlines](adr/0036-consumer-timeouts.md) | Before changing delivery timeouts, deadline ordering, timeout notifications or dispatch renewal. |
| [0037 – Direct Reply-To](adr/0037-direct-reply-to.md) | Before changing volatile reply addresses, RPC routing, dynamic sources or unlogged reply partitions. |
| [0038 – Channel transactions](adr/0038-channel-transactions.md) | Before changing Tx.Select, commit, rollback, staged settlements or PostgreSQL batch framing. |
| [0039 – AMQP 1.0 local transactions](adr/0039-local-transactions.md) | Before changing coordinator links, local IDs, transactional transfers, dispositions or discharge. |
| [0040 – Operational snapshots and bounded shutdown](adr/0040-observability-and-drain.md) | Before changing the HTTP worker, sampled database statistics, readiness or signal handling. |
| [0041 – Handshake admission and SASL pacing](adr/0041-handshake-admission.md) | Before changing pre-open permits, source accounting, accept pacing or authentication deferrals. |
| [0042 – Database accounts and asynchronous password checks](adr/0042-database-accounts.md) | Before changing account commands, password hashing, grant storage or asynchronous SASL verification. |
| [0043 – Active account revocation](adr/0043-active-grant-revocation.md) | Before changing grant revisions, revalidation deadlines or forced disconnects after revocation. |
| [0044 – Resource permissions](adr/0044-resource-permissions.md) | Before changing permission regex compilation, table validation or resource authorization on either protocol. |
| [0045 – Topic permissions](adr/0045-topic-permissions.md) | Before changing routing-key authorization, topic snapshots, copied destinations or permission inspection. |
| [0046 – User tags and account inspection](adr/0046-user-tags.md) | Before changing tag storage, account metadata or paginated user inspection. |
| [0047 – Virtual hosts](adr/0047-virtual-hosts.md) | Before changing listener host selection, PostgreSQL session scope, grant administration or cross-host isolation. |
| [0048 – Shared connection limits](adr/0048-connection-limits.md) | Before changing login reservations, connection quotas, grant lease renewal or crash cleanup. |
| [0049 – Shared channel limits](adr/0049-channel-limits.md) | Before changing account channel caps, session admission, rejection handshakes or lease channel counters. |
| [0050 – Quorum queue semantics](adr/0050-quorum-queues.md) | Before changing queue types, quorum priorities, return ordering, expiry or delivery defaults. |
| [0051 – AMQP 1.0 management links](adr/0051-amqp10-management.md) | Before changing management pairs, queue inspection, request credit, correlation IDs or Basic long-long interoperability. |
| [0052 – AMQP 1.0 topology management](adr/0052-amqp10-topology.md) | Before changing management exchange operations, binding locations, lookup bounds or queue info maps. |
| [0053 – Anonymous SASL test login](adr/0053-anonymous-test-login.md) | Before changing AMQP 1.0 SASL advertisements, trace handling or the test guest. |
| [0054 – Local random exchanges](adr/0054-local-random-exchange.md) | Before changing random queue selection, locality, binding restrictions or exchange extension metadata. |
| [0055 – Queue metadata and logical broker identity](adr/0055-queue-metadata.md) | Before changing application arguments, leader locators, reported membership or database identity checks. |
| [0056 – Queue length and overflow policies](adr/0056-queue-policies.md) | Before changing policy patterns, precedence, live updates or queue eviction. |
| [0057 – Alternate exchange policies](adr/0057-exchange-policies.md) | Before changing exchange policy matching, declaration precedence or routing invalidation. |
| [0058 – Queue expiry and consumer timeout policies](adr/0058-queue-policy-timers.md) | Before changing timer precedence, idle period preservation or live delivery timeout changes. |
| [0059 – Queue body byte policies](adr/0059-queue-byte-policies.md) | Before changing ready body byte tracking, legacy initialization or byte limit precedence. |
| [0060 – Delivery limit and dead-letter policies](adr/0060-retry-policies.md) | Before changing delivery-limit precedence, dead-letter policy selection or pending route snapshots. |
| [0061 – Typed AMQP bodies](adr/0061-typed-bodies.md) | Before changing section validation, the reserved Basic type or cross-protocol body mapping. |
| [0062 – Typed message identifiers](adr/0062-message-identifiers.md) | Before changing message or correlation ID conversion and reserved Basic spellings. |
| [0063 – Addresses, groups and delivery annotations](adr/0063-message-addresses.md) | Before changing subject routing, address and group headers or delivery annotation handling. |
| [0064 – Exact subject filters](adr/0064-exact-subject-filters.md) | Before changing source filter negotiation, eligibility or skipped FIFO entries. |
| [0065 – Topic subject filters](adr/0065-topic-subject-filters.md) | Before changing wildcard negotiation, compiled subject masks or filtered arbitration. |
| [0066 – Subject filters on priority and quorum queues](adr/0066-ranked-filters.md) | Before changing filtered priority cycles, quorum return order or aggregate skip limits. |
| [0067 – AMQP 0-9-1 login, confirms and connection closure](adr/0067-amqp091-compatibility.md) | Before changing AMQPLAIN, secret updates, server identity, cumulative confirms or close handling. |
| [0068 – Message slots and Basic content header limits](adr/0068-message-size-and-header-limits.md) | Before changing CLI message memory, Basic header capacity or body fragmentation. |
| [0069 – Validated publisher user IDs](adr/0069-validated-user-id.md) | Before changing how client publications assert identity or how stored user IDs are forwarded. |
| [0070 – AMQP 0-9-1 framing, binding defaults and death counts](adr/0070-amqp091-wire-compatibility.md) | Before changing malformed frame handling, implicit queue binding keys or x-death wire counts. |
| [0071 – Staged delivery tags](adr/0071-staged-delivery-tags.md) | Before changing transactional settlements, batch storage bounds or duplicate tag handling. |
| [0072 – Exchange auto-deletion and declaration compatibility](adr/0072-topology-lifetime.md) | Before changing cascading exchange cleanup, unbind semantics, declaration names or conflicts over exclusive ownership. |
| [0073 – Global prefetch](adr/0073-global-prefetch.md) | Before changing how channel credit gates automatic deliveries. |
| [0074 – Plain queue addresses](adr/0074-plain-queue-addresses.md) | Before changing AMQP 1.0 plain address resolution, automatic queue creation or attach permissions. |
| [0075 – Omitted message body](adr/0075-omitted-body.md) | Before changing how AMQP 1.0 distinguishes absent bodies from empty Data. |
| [0076 – Exchange application fields](adr/0076-exchange-application-fields.md) | Before changing how exchange arguments affect redeclaration. |
| [0077 – First acquirer](adr/0077-first-acquirer.md) | Before changing how the AMQP 1.0 first-acquirer flag maps to Basic or redeliveries. |
| [0078 – Consumer publish hint](adr/0078-consumer-publish-hint.md) | Before changing how local publishes wake idle consumers. |
| [0079 – AMQP 1.0 transport errors](adr/0079-amqp10-transport-errors.md) | Before changing how malformed performatives and channel violations close AMQP 1.0 connections. |
| [0080 – Session Flow errors](adr/0080-session-flow-errors.md) | Before changing how invalid Flow ends a session or releases its resources. |
| [0081 – Foreign transaction IDs](adr/0081-foreign-transaction-ids.md) | Before changing transaction ID decoding or the range of valid pool tokens. |
| [0082 – Dead-letter wakeup](adr/0082-dead-letter-wakeup.md) | Before changing how committed rejections schedule forwarding. |
| [0083 – Coordinator outcomes](adr/0083-coordinator-outcomes.md) | Before changing how coordinator errors respect Source outcomes and release active transactions. |
| [0084 – Unsettled deliveries](adr/0084-unsettled-deliveries.md) | Before changing delivery slots, progress, range settlement or per-claim deadlines. |
| [0085 – Receiver suspension](adr/0085-receiver-suspension.md) | Before changing non-closing Detach, receiver resumption, or suspended registration cleanup. |
| [0086 – Dynamic queues](adr/0086-dynamic-queues.md) | Before changing dynamic termini, link-owned queue creation, lease renewal or deletion. |
| [0087 – Dynamic lifetimes](adr/0087-dynamic-lifetimes.md) | Before changing dynamic queue membership, lifetime policies or cleanup on drain. |
| [0088 – Publisher credit](adr/0088-publisher-credit.md) | Before changing publisher bursts, session window replenishment or handle errors. |
| [0089 – Zero-TTL handoff](adr/0089-zero-ttl-handoff.md) | Before changing immediate delivery, subscription readiness, expiry reservations or publish wakeups. |
| [0090 – Transactional returns and recovery](adr/0090-transaction-returns-and-recovery.md) | Before changing mandatory returns, deleted transaction targets or recovery of staged settlements. |
| [0091 – Dead-letter forwarding](adr/0091-dead-letter-forwarding.md) | Before changing single rejection forwarding, outbox leases or expiry discovery. |
| [0092 – Queue argument equivalence](adr/0092-queue-argument-equivalence.md) | Before changing application arrays, queue metadata validation or redeclaration. |
| [0093 – Competing pulls](adr/0093-competing-pulls.md) | Before changing scheduling between Basic.Get and local consumers. |
| [0094 – Modulus hash exchanges](adr/0094-modulus-hash-exchange.md) | Before changing modulus routing, slot order or Erlang hash compatibility. |
| [0095 – Settlement forwarding](adr/0095-settlement-forwarding.md) | Before changing dead-letter reservations, bulk rejection or requeue forwarding. |
| [0096 – AMQP 0-9-1 SASL negotiation](adr/0096-basic-sasl-negotiation.md) | Before changing anonymous login or authentication failure notifications. |
| [0097 – Direct AMQP 1.0](adr/0097-direct-amqp10.md) | Before changing direct header admission, guest access or pre-settled credit refresh. |
| [0098 – Corrupt frame prefixes](adr/0098-corrupt-frame-prefix.md) | Before changing AMQP 1.0 prefix errors or terminal transport cleanup. |
| [0099 – Quorum consumer activity](adr/0099-quorum-activity.md) | Before changing AMQP 1.0 consumer activity reports or standby probes. |
| [0100 – JMS type selectors](adr/0100-jms-type-selectors.md) | Before changing selector parsing, compiled subject filters or the migration commit boundary. |
| [0101 – Boolean selectors](adr/0101-boolean-selectors.md) | Before changing selector precedence, truth masks or constant predicate encoding. |
| [0102 – Duplicate link names](adr/0102-duplicate-link-names.md) | Before changing duplicate Attach handling or link slot exhaustion. |
| [0103 – Application-property selectors](adr/0103-property-selectors.md) | Before changing selector types, missing values or filtered delivery eligibility. |
| [0104 – Selector patterns and ranges](adr/0104-selector-patterns.md) | Before changing LIKE, ESCAPE, BETWEEN or Unicode pattern matching. |
| [0105 – Source default outcome](adr/0105-source-default-outcome.md) | Before changing default outcomes, omitted disposition state or source reply sizes. |
| [0106 – Link-specific returns](adr/0106-undeliverable-here.md) | Before changing Modified, subscription exclusions or eligibility after requeue. |
| [0107 – Modified annotations](adr/0107-modified-annotations.md) | Before changing annotation updates, returned properties or their dead-letter handoff. |
| [0108 – Publisher settlement](adr/0108-publisher-second.md) | Before changing publisher settlement, inbound credit or sender disposition ranges. |
| [0109 – Selector arithmetic](adr/0109-selector-arithmetic.md) | Before changing selector numeric promotion, expression precedence or property comparisons. |
| [0110 – Floating-point selectors](adr/0110-selector-floating.md) | Before changing selector decimal parsing, floating promotion or non-finite property handling. |
| [0111 – Standard JMS selector headers](adr/0111-selector-headers.md) | Before changing selector header defaults, identifier rendering or precedence over application properties. |
| [0112 – Offline definitions](adr/0112-topology-definitions.md) | Before changing topology import, export, policy transfer or JSON field conversion. |
| [0113 – Permission transfer](adr/0113-permission-transfer.md) | Before changing how definitions transfer account or topic grants. |
| [0114 – Retained streams](adr/0114-retained-streams.md) | Before changing stream declarations, offset reads, retention or stream settlements. |
| [0115 – AMQP 1.0 stream receivers](adr/0115-stream-receivers.md) | Before changing stream filter negotiation, credit or delivery annotations. |
| [0116 – Stream retention policies](adr/0116-stream-policies.md) | Before changing stream policy precedence, expiration or definitions transfer. |
| [0117 – Publish statement reuse](adr/0117-publish-statement-reuse.md) | Before changing default exchange SQL, Bind reuse or retry after statement invalidation. |
| [0118 – Dead-letter scheduling](adr/0118-dead-letter-scheduling.md) | Before changing background poll delays for unavailable routes. |
| [0119 – Republished Basic death history](adr/0119-republished-death-history.md) | Before changing imported death metadata, compression or trust boundaries. |
| [0120 – Pending dead-letter metrics](adr/0120-dead-letter-metrics.md) | Before changing pending count, oldest age, or the supporting source index. |
| [0121 – Basic connection close](adr/0121-basic-connection-close.md) | Before changing graceful connection cleanup or multi-channel requeue ordering. |
| [0122 – Reuse the routing plan](adr/0122-route-snapshot.md) | Before changing exchange snapshot lookups, direct key filtering, dead-letter claim lookups or their budgets. |
| [0123 – Fragment window updates](adr/0123-fragment-window-update.md) | Before changing session echo requests on stalled AMQP 1.0 transfers. |
| [0124 – Publisher pressure notifications](adr/0124-publisher-pressure.md) | Before changing message pool watermarks, blocked publisher deadlines or blocked/unblocked negotiation. |
| [0125 – Publisher credit under pressure](adr/0125-publisher-pressure-credit.md) | Before changing AMQP 1.0 credit during message buffer pressure. |
| [0126 – Database pressure](adr/0126-database-pressure.md) | Before changing PostgreSQL session reservations, publisher admission or the database pressure alarm. |
| [0127 – Delivery statement reuse](adr/0127-delivery-statement-reuse.md) | Before changing delivery and settlement Parse reuse, retained Bind ranges or invalidation recovery. |
| [0128 – Shared virtual host channel limits](adr/0128-vhost-channel-limits.md) | Before changing host channel and session admission, accounting, lease reclamation or definitions transfer. |
| [0129 – TLS termination](adr/0129-tls-proxy.md) | Before changing TLS termination, Unix listener trust, forwarding headers or source admission. |
| [0130 – Certificate authentication](adr/0130-certificate-authentication.md) | Before changing SASL EXTERNAL, client certificate mapping or certificate-backed account admission. |
| [0131 – Cross-session link recovery](adr/0131-cross-session-links.md) | Before changing directional link ownership across sessions, source expiry, session cleanup or reattachment. |
| [0132 – Durable receiver configurations](adr/0132-durable-receivers.md) | Before changing durable source identity, expiry, ownership or stream checkpoints. |
| [0133 – Early dispositions](adr/0133-early-dispositions.md) | Before changing partial delivery settlement, claim registration or transfer deadlines. |
| [0134 – Heartbeats during commits](adr/0134-heartbeats-during-commit.md) | Before changing heartbeat scheduling, partial heartbeat writes or socket interest during database waits. |
| [0135 – Transactional acquisition](adr/0135-transactional-acquisition.md) | Before changing transactional receiver credit, rollback capacity or acquisition settlement. |
| [0136 – Dynamic queue distribution modes](adr/0136-dynamic-distribution-modes.md) | Before changing dynamic node properties, distribution mode negotiation or the generated Source and Target maps. |
| [0137 – Publisher delivery tags](adr/0137-publisher-delivery-tags.md) | Before changing delivery tag identity, publisher window storage or Transfer handling across Detach. |
| [0138 – Errant links](adr/0138-errant-links.md) | Before changing how errors affect handle reuse, disposition ranges or incoming delivery sequences. |
| [0139 – Directional AMQP 1.0 link handles](adr/0139-directional-handles.md) | Before changing session handle limits, assignment or remapping on reattachment. |
| [0140 – Fragmented management responses](adr/0140-management-fragments.md) | Before changing management reply fragmentation, session window resumption or paired cleanup. |
| [0141 – Drain management response links](adr/0141-management-drain.md) | Before changing management drain, credit return or drain Flow retry behavior. |
| [0142 – Fixed publisher recovery](adr/0142-fixed-publisher-recovery.md) | Before changing fixed target expiry, publisher reattachment or identity across suspension. |
| [0143 – Unsettled publishers](adr/0143-unsettled-publishers.md) | Before changing publisher outcome retention, unsettled map reconciliation or resumed transfers. |
| [0144 – Replay fragments](adr/0144-replay-fragments.md) | Before changing partial delivery reservations, replay byte accounting or cleanup. |
| [0145 – Dynamic publisher recovery](adr/0145-dynamic-publisher-recovery.md) | Before changing dynamic target expiry, retained publisher membership or recovery frame limits. |
| [0146 – Durable targets](adr/0146-durable-targets.md) | Before changing queue publisher configuration, lease fencing, transaction routing rows or discharge generations. |
| [0147 – Durable exchange publishers](adr/0147-durable-exchanges.md) | Before changing exchange target settings, lease identity or guarded routing snapshots. |
| [0148 – Durable publisher outcomes](adr/0148-durable-outcomes.md) | Before changing level 2 publisher recovery, outcome storage or settlement checkpoints. |
| [0149 – Transactional publisher recovery](adr/0149-transactional-outcomes.md) | Before changing provisional checkpoints, discharge snapshots or recovery of transactional tags. |
| [0150 – Receiver terminal recovery](adr/0150-receiver-terminal-resume.md) | Before changing terminal receiver maps, resumed transfer credit or settlement after reattachment. |
| [0151 – Receiver payload replay](adr/0151-receiver-payload-replay.md) | Before changing delivery tag reuse, replay reads, retained offsets or settlement after payload replay. |
| [0152 – Durable stream windows](adr/0152-durable-stream-windows.md) | Before changing level 2 stream sources, saved offsets, recovery leases or stream delivery tags. |
| [0153 – Stream acquisition](adr/0153-stream-acquisition.md) | Before changing transactional stream claims, cursor rollback or durable transactional Transfer framing. |
| [0154 – Interrupted stream acquisition](adr/0154-interrupted-stream-acquisition.md) | Before changing provisional offsets, discharge fencing, takeover rewind or filtered transactional credit. |
| [0155 – Stream selection](adr/0155-stream-selection.md) | Before changing combined filters, stream predicate scans or continuation credit. |
| [0156 – Refused source credit](adr/0156-refused-source-credit.md) | Before changing how initial Flow crosses a null Source and error Detach. |
| [0157 – Received recovery](adr/0157-received-recovery.md) | Before changing partial receiver suspension, payload release or Received states on Attach. |
| [0158 – Durable work queues](adr/0158-durable-work-queues.md) | Before changing parked deliveries, work-queue recovery, source ownership or provisional work claims. |
| [0159 – Parked delivery metrics](adr/0159-parked-delivery-metrics.md) | Before changing durable receiver sampling, parked body totals or observation truncation. |
| [0160 – Durable receiver administration](adr/0160-receiver-administration.md) | Before changing receiver inspection, pagination or offline removal. |
| [0161 – Listener frame capacity](adr/0161-frame-capacity.md) | Before changing CLI frame memory limits or directional Open negotiation. |
| [0162 – Listener pool accounting](adr/0162-pool-accounting.md) | Before changing startup pool layouts, dry-run totals or the aggregate allocation limit. |
| [0163 – Linux descriptor capacity and startup signals](adr/0163-descriptor-capacity.md) | Before changing file descriptor limits, accept backoff, signalfd setup or database startup cancellation. |
| [0164 – Listener memory and cgroup v2 admission](adr/0164-cgroup-memory.md) | Before changing socket buffers, startup memory estimates, cgroup checks or transparent huge pages. |
| [0165 – Service notifications and watchdog progress](adr/0165-service-watchdog.md) | Before changing systemd notification settings, worker progress sampling or watchdog scheduling. |
| [0166 – AMQP 1.0 broker identity](adr/0166-open-properties.md) | Before changing Open properties, broker version reporting or the handshake byte budget. |
| [0167 – Serving process restrictions](adr/0167-process-restrictions.md) | Before changing CLI privilege checks, Landlock, worker startup order or the systemd service. |
| [0168 – Bounded process logging](adr/0168-bounded-logging.md) | Before changing stderr handling, log queue capacity, notices, sampling or log loss accounting. |
| [0169 – AMQP 1.0 anonymous relay](adr/0169-anonymous-relay.md) | Before changing null Target addresses, per-message destination lookup or relay failure outcomes. |
| [0170 – AMQP property filters](adr/0170-filter-expressions.md) | Before changing property filter maps, comparison semantics or normalized receiver configurations. |
| [0171 – Creation time](adr/0171-creation-time.md) | Before changing Basic timestamp precision, the creation-time extension or JMSTimestamp selection. |
| [0172 – Binary AMQP Value sections](adr/0172-binary-values.md) | Before changing how raw binary Value and Data sections survive Basic forwarding. |
| [0173 – Disposition errors](adr/0173-disposition-errors.md) | Before changing session errors for ambiguous delivery ranges, settled progress or premature receiver settlement. |
| [0174 – Peer receive window](adr/0174-peer-receive-window.md) | Before changing how next-incoming-id advances, in-flight frames or receive window rollover are validated. |
