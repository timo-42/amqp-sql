# ADR 0010: Use PostgreSQL so it stays healthy for years

- **Status:** Accepted
- **Date:** 2026-12-18
- **Refines:** [ADR 0001](0001-amqp-broker-backed-by-sql.md) (storage: `SKIP
  LOCKED` and `LISTEN/NOTIFY`) and
  [ADR 0003](0003-acknowledge-only-committed-state.md) (commit outcome
  unknown)

## Context

PostgreSQL is the broker's only state store. Using it as a queue is well
understood, and so are the ways it fails. Most of those failures build up
slowly and silently and then arrive all at once.

- **Dead tuples and the xmin horizon.**
  - Every enqueue, claim and ack leaves a dead row version. VACUUM cannot
    remove dead rows while any snapshot that might see them is open.
  - Dequeues using `ORDER BY … LIMIT … FOR UPDATE SKIP LOCKED` walk the dead
    index entries, so dequeue cost grows, the backlog grows, and the system
    spirals.
  - Brandur showed one long transaction making a queue's recovery
    "hopeless"
    ([brandur.org](https://brandur.org/postgres-queues)).
  - PlanetScale reproduced it on PostgreSQL 18. Several overlapping 40 s
    analytics queries acted like one transaction that never ended
    ([PlanetScale](https://www.planetscale.com/blog/keeping-a-postgres-queue-healthy)).
  - Microsoft reports queue tables of tens of GB holding a few MB of live
    data
    ([Microsoft](https://techcommunity.microsoft.com/blog/adforpostgresql/potential-consequences-of-using-postgres-as-a-job-queue/4514332)).
  - The horizon can also be held back by idle-in-transaction sessions,
    forgotten prepared transactions, replication slots and replicas with
    `hot_standby_feedback`
    ([docs](https://www.postgresql.org/docs/current/routine-vacuuming.html),
    [GitLab runbook](https://runbooks.gitlab.com/patroni/pg_xid_wraparound_alert/)).
- **What PgQ/Skytools does instead.** It never deletes rows: it rotates
  tables and reclaims them with `TRUNCATE`, so dead tuples cannot pile up
  ([PgQue](https://raw.githubusercontent.com/NikolayS/pgque/main/docs/concepts.md)).
- **Transaction ID wraparound.** When the 32-bit XID counter is close to
  wrapping, PostgreSQL stops accepting writes.
  - Sentry was down for most of a working day
    ([Sentry](https://blog.sentry.io/transaction-id-wraparound-in-postgres)).
  - Mandrill was down for about two days. The problem had been seen months
    earlier and filed as a backlog ticket
    ([Mailchimp](https://mailchimp.com/what-we-learned-from-the-recent-mandrill-outage/)).
  - Multixacts come from `FOR SHARE` locks and foreign-key checks. They have
    their own limits and cause SLRU contention in `SKIP LOCKED` queues
    ([AWS](https://aws.amazon.com/blogs/database/multixacts-in-postgresql-usage-side-effects-and-monitoring)).
- **`SKIP LOCKED` cliffs.** 256 workers on one queue table drove 80 cores to
  100%, because every worker re-skipped the same locked and dead head rows
  ([pgsql-performance](https://www.postgresql.org/message-id/CA%2BhUKGKri4MSsOa%2B5FxduxO4Cd2kt9gwYn%2B9tCYkLpwyxngcsw%40mail.gmail.com)).
  `SKIP LOCKED` is also not FIFO when several workers compete.
- **LISTEN/NOTIFY.**
  - A transaction that has called `NOTIFY` takes a database-wide lock while
    it commits, so notifying commits run one at a time and group commit is
    lost. Recall.ai had three outages from this
    ([Recall.ai](https://recall.ai/blog/postgres-listen-notify-does-not-scale)),
    and DBOS measured a ceiling of about 2.9k notifying writes per second
    ([DBOS](https://dbos.dev/blog/postgres-listen-notify-scalability)).
  - The notification queue is 8 GB, and once it is full, commits fail.
  - Notifications sent while a listener is disconnected are lost.
  - LISTEN does not work through PgBouncer in transaction-pooling mode
    ([NOTIFY](https://www.postgresql.org/docs/current/sql-notify.html),
    [PgBouncer](https://www.pgbouncer.org/features.html)).
- **Commit outcome unknown.** If the connection drops during `COMMIT`, the
  client cannot know whether it committed. `pg_xact_status()` exists for
  exactly this case
  ([docs](https://www.postgresql.org/docs/current/functions-info.html)).
  Cancelling a synchronous-replication wait leaves a transaction committed
  locally but not replicated
  ([pgsql-hackers](https://www.postgresql.org/message-id/CALj2ACUrOB59QaE6%3DjF2cFAyv1MR7fzD8tr4YM5%2BOwEYG1SNzA%40mail.gmail.com)).
- **Failover, connections and prepared statements.**
  - Managed failover changes DNS
    ([RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.MultiAZ.Failover.html)).
  - Prepared statements are gone after a reconnect.
  - DDL can invalidate cached plans ("cached plan must not change result
    type"), and the wire protocol cannot fix that
    ([pgsql-hackers](https://www.postgresql.org/message-id/2950.1711729266@sss.pgh.pa.us)).
- **Durability settings.**
  - Since fsyncgate (2018), PostgreSQL panics on fsync failure, and
    `data_sync_retry` must stay `off`
    ([wiki](https://wiki.postgresql.org/wiki/Fsync_Errors)).
  - Asynchronous replication can lose committed transactions on failover
    ([Patroni](https://patroni.github.io/latest/replication_modes.html)).
- **Counter overflow, TOAST and disk.**
  - An `integer` foreign key to a `bigint` key stopped Buildkite
    ([Buildkite](https://buildkitestatus.com/incidents/63zxhjsysszc)).
  - High-churn TOAST tables stall when their 32-bit OIDs wrap
    ([AWS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Appendix.PostgreSQL.CommonDBATasks.TOAST_OID.html)).
  - A full WAL disk shuts PostgreSQL down
    ([Crunchy](https://www.crunchydata.com/blog/postgres-is-out-of-disk-and-how-to-recover-the-dos-and-donts)).

## Decision

**The broker uses PostgreSQL so that its own workload cannot degrade the
database over time. Space is reclaimed without relying on VACUUM. No
transaction is long. XIDs and multixacts are used sparingly. Notifications
are only hints. The broker checks the database's health and settings itself,
and slows clients down before PostgreSQL reaches a hard limit.**

### Invariants: storage layout and transactions

| ID | Invariant | Verified by |
|---|---|---|
| P1 | **Space is reclaimed by TRUNCATE or DROP, not VACUUM.** Message storage is partitioned by sequence or time range. A partition is reclaimed with `TRUNCATE` or `DETACH`/`DROP` once no live message references it. The hot path never relies on VACUUM keeping up with `DELETE`/`UPDATE` on large tables. Small tables of mutable state (leases, cursors) are allowed and kept small. | 24 h soak with one session holding a snapshot open the whole time: dequeue latency stays flat and dead tuples in hot tables stay below a fixed bound |
| P2 | **Pinned partitions are visible and bounded.** A partition held back by an old unacked message, or by a slow stream consumer, is reported with its owner. Queue limits, TTL, `consumer_timeout` (ADR 0006 D6) and dead-lettering bound how long a single message can pin storage. | test with a single unacked message among millions: storage stays bounded |
| P3 | **No transaction spans a client round trip.** A broker transaction is never held open while waiting for an AMQP client, including during 0-9-1 `tx` and 1.0 transactional work: those are buffered in bounded memory and applied in one database transaction at commit. Unacked deliveries are rows in a state, not open transactions or held row locks. | review rule; `pg_stat_activity` check in integration tests: no broker session is idle in a transaction |
| P4 | **Dequeue cost does not depend on history.** Fetching the next messages is an index seek on a monotonic key from a stored cursor (`WHERE seq > $cursor ORDER BY seq LIMIT n`), not a scan from the head of a shared table. Priorities use one sub-stream per priority level, each with its own cursor. | benchmark: dequeue cost is the same after 10⁸ consumed messages as at the start |
| P5 | **One dispatcher per queue.** Each queue's dispatch is owned by one instance at a time, through a lease ([ADR 0008](0008-contain-failures-crash-only.md) F9). Other instances do not race over the same head rows with `SKIP LOCKED`. This also preserves AMQP per-queue ordering. | simulation with several instances: no double delivery while leases are held; failover moves dispatch within the lease TTL |
| P6 | **XIDs are spent sparingly.** Read-only work does not assign an XID. Publishes and acks are group-committed so XIDs per message are well below one. | load test: `age(datfrozenxid)` grows at most at the expected rate per committed batch |
| P7 | **No multixacts on the hot path.** Hot tables have no foreign keys, and the broker never uses `FOR SHARE`/`FOR KEY SHARE`. The broker enforces referential integrity itself. | load test: `mxid_age(datminmxid)` does not move apart from background drift |
| P8 | **64-bit everything.** Every id, sequence and counter column is `bigint`, and every sequence is `bigint ... NO CYCLE`. Message bodies are stored with a deliberately chosen storage strategy, and their TOAST data is reclaimed together with its partition (P1). | schema lint test in CI rejects `integer`/`serial` ids |

### Invariants: notifications and connections

| ID | Invariant | Verified by |
|---|---|---|
| P9 | **NOTIFY is a hint.** Correctness never depends on a notification. Every waiter also polls at a bounded interval and does a full catch-up after every reconnect. | chaos test that drops all notifications: every message is still delivered within the poll interval |
| P10 | **Publish and ack transactions never call NOTIFY.** Wake-ups are coalesced to at most one `NOTIFY` per channel per tick and sent from a separate short transaction, or carried over a broker-to-broker path. | review rule; test that publish commit throughput does not depend on the number of listeners |
| P11 | **A dedicated, direct LISTEN connection.** It is never pooled and never inside a transaction. At startup the broker checks that a `LISTEN` plus a loopback `NOTIFY` arrives, which also detects transaction-pooling PgBouncer, and refuses to start if not. It monitors `pg_notification_queue_usage()`. | integration test behind PgBouncer in transaction mode: startup refuses with a clear error |
| P12 | **Connections set their own safety settings.** Each session sets the timeouts from [ADR 0006](0006-bound-every-wait-and-loop.md) D7 and `synchronous_commit`, so a role or database default cannot weaken them. It checks `pg_is_in_recovery() = false` and `transaction_read_only = off`. DNS is re-resolved on every reconnect. When the server becomes read-only (SQLSTATE `25006`) or is in recovery, the whole pool is dropped and rebuilt. | failover test (Patroni or a promoted replica): the broker follows the new primary without a restart |
| P13 | **Prepared statements are re-prepared on every new connection.** On `26000` (unknown statement) or `0A000` (cached plan changed) the broker re-prepares and retries once. Queries name their columns, never `SELECT *`. | test: run a migration while traffic flows |
| P14 | **The connection budget is checked.** The pool has a fixed size. At startup the broker reads `max_connections` and `superuser_reserved_connections` and counts sessions with its own `application_name`. It refuses to start if adding its pool would exceed the limit. | integration test with a low `max_connections` |

### Invariants: durability and commit outcome

| ID | Invariant | Verified by |
|---|---|---|
| P15 | **Durability settings are checked.** At startup and on every reconnect the broker requires `fsync = on`, `full_page_writes = on`, `data_sync_retry = off`, a supported `server_version_num`, and `synchronous_commit` set to `on` or stricter in its own session (ADR 0003). It refuses to serve otherwise, unless started with an explicit unsafe override. It reports whether `synchronous_standby_names` is empty (single-node durability) in its health output. | integration tests with each setting wrong |
| P16 | **Commit outcome unknown is resolved, not guessed.** Before `COMMIT`, every durable transaction records its XID (`pg_current_xact_id()`). If the connection is lost during `COMMIT`, the broker asks `pg_xact_status()` on a new connection, within a deadline. It sends confirms and `accepted` only for `committed`; for `aborted` it sends nack/rejected. If the status cannot be learned, it closes the affected channels and links as ADR 0003 requires. | fault test: cut the database connection right after `COMMIT` is sent, 10,000 times: 0 lost confirmed messages, 0 confirms for aborted transactions |
| P17 | **Publishes are idempotent.** Each stored publish carries a key, such as (instance, connection, channel, publish sequence) or the 1.0 delivery id. Re-applying a transaction whose first attempt committed changes nothing. | the same test as P16, checking for duplicate rows |
| P18 | **A commit's synchronous-replication wait is never cancelled.** Cancelling it would leave the transaction committed locally without the promised replication. The only way to bound it is to close the connection and treat the outcome as unknown (P16). | review rule; test with a stalled synchronous standby |

### Invariants: health and limits

| ID | Invariant | Verified by |
|---|---|---|
| P19 | **Hard limits are never reached by surprise.** The broker exports and alerts on each of these, with default thresholds well before PostgreSQL's own limits: `age(datfrozenxid)`, `mxid_age(datminmxid)`, the oldest `backend_xmin`/transaction age, `pg_prepared_xacts` age, replication slot `xmin`/`catalog_xmin` age and retained WAL, dead tuples and index size per live row on its tables, sequence headroom, and notification queue usage. Each alert names who is holding the horizon. | integration test creates each condition and expects the alert |
| P20 | **The broker refuses to make things worse.** Above a critical XID or MXID age it refuses to start, and when already running it blocks publishers (ADR 0007), with a log entry saying why. | test with a database near the threshold |
| P21 | **Storage has a broker-side watermark.** Total queue bytes have a configured limit. The broker applies flow control or `resource-limit-exceeded` before PostgreSQL's disk fills. | test: fill to the watermark; publishers are blocked and the database stays up |
| P22 | **Maintenance is incremental.** Purges of large queues, partition creation and reclamation, and migrations run in bounded batches under `lock_timeout` (ADR 0006 D8), and never in one unbounded transaction. | test: purge 10 million messages while publishing; publish p99 stays within budget |

## Consequences

- The storage layout is more complex than "one messages table with `SKIP
  LOCKED`". ADR 0001's description of fetching with `SKIP LOCKED` becomes,
  at most, a detail inside a single dispatcher (P5). Waking consumers through
  `LISTEN/NOTIFY` stays, but only as a hint (P9).
- A long-running query by someone else on the same database degrades the
  broker gracefully instead of making it spiral.
- The broker needs database monitoring queries and a few privileges
  (reading `pg_stat_activity`, `pg_replication_slots`, `pg_prepared_xacts`),
  which have to be documented for operators.
- PgBouncer in transaction-pooling mode is not supported for the broker's
  own connections.
- Per-queue dispatch ownership means one queue's dispatch throughput is
  limited to what one instance can do. Spreading many queues over instances
  is the way to scale.

## Open questions

- Partition granularity (per queue, per group of queues, or by time) and
  how stream queues with offset-based consumers fit into P1.
- Lease mechanics for P5: a table of leases with TTL, or session advisory
  locks on the direct connection.
- Whether the PostgreSQL 19 LISTEN/NOTIFY changes remove the global commit
  lock. Sources disagree, so P10 assumes the lock is still there.
- Minimum supported PostgreSQL version (17 for `transaction_timeout`?).
