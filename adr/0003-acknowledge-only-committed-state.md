# ADR 0003: Acknowledge only what the database has committed

- **Status:** Accepted
- **Date:** 2026-12-18

## Context

The broker will have internal buffers, queues and batches (see
[ADR 0002](0002-static-memory-allocation.md)), and it may hold work in
memory before it reaches the database. AMQP 0-9-1 and AMQP 1.0 both have
replies that a client is entitled to treat as a durability promise: once the
client sees them, it may discard its own copy of the message.

If the broker sends such a reply while the data only exists in its memory, a
crash loses data that the client believes is safe. Internal design choices
must never be able to cause that.

## Decision

**The database commit is the only point of durability. Every protocol reply
that promises durability is sent only after the database transaction that
makes the promise true has committed.**

How the broker queues, buffers or batches work internally is irrelevant to
this rule. In-memory state is a cache of the database, never a source of
truth for anything already promised to a client.

### Replies that wait for a commit

| Protocol reply | Commit it waits for |
|---|---|
| 0-9-1 `basic.ack` to a publisher (confirm mode) | message stored in every queue it was routed to |
| 0-9-1 `tx.commit-ok` | all publishes and acks of the transaction |
| 0-9-1 `exchange.declare-ok`, `queue.declare-ok`, `queue.bind-ok`, `queue.unbind-ok`, `exchange.bind-ok`, `exchange.unbind-ok`, `queue.delete-ok`, `exchange.delete-ok`, `queue.purge-ok` (durable entities) | topology change |
| 1.0 disposition `accepted` for an unsettled incoming transfer | message stored in every target queue |
| 1.0 disposition settling a consumer's `accepted` (receiver settle mode `second`) | message removal |
| 1.0 `declared` / discharge outcome on the transaction coordinator | all work of the transaction |
| Definition import, user/permission/policy changes (CLI) | the change itself |

A consumer acknowledgement (0-9-1 `basic.ack`/`nack`/`reject`, 1.0
`accepted`/`rejected`/`released`/`modified`) is applied to the database
before the message's delivery slot is freed or the message is redelivered.

### What the broker is allowed to do

- **Group commit**: combine work from many clients into one database
  transaction, as long as no reply is sent before that transaction commits.
- **Pipelining**: keep reading and routing while commits are in flight, as
  long as the replies wait.
- **Deliver only committed messages**: a message is delivered to a consumer
  only after the transaction that stored it has committed.

### When no promise is made

Publishes without confirms or transactions (0-9-1 plain `basic.publish`,
1.0 pre-settled transfers) carry no durability promise in the protocol. The
broker still writes them to the database, but may batch them, and a crash
can lose messages that have not been committed yet. This is the protocol's
contract, and it is documented for users.

### When the commit fails or its outcome is unknown

- **Commit failed**: the promise is not made. 0-9-1 sends `basic.nack` (or
  closes the channel for `tx.commit`); 1.0 sends `rejected` or `released`.
- **Outcome unknown** (database connection lost during `COMMIT`): the broker
  first tries to learn the outcome with `pg_xact_status()` on a new
  connection, within a deadline, and answers according to it
  ([ADR 0010](0010-postgresql-usage-invariants.md) P16). If the outcome
  cannot be learned, it does not answer. It closes the affected
  channels/links, which makes clients republish. Duplicates are allowed by
  at-least-once delivery; loss is not.

### Database durability settings

The commit must actually be durable:

- PostgreSQL: `synchronous_commit` must be `on` or stricter
  (`remote_write`/`remote_apply` for replicated setups). The broker checks
  this at startup and refuses to run with `off` or `local` unless explicitly
  overridden.
- SQLite: exempt. The in-memory SQLite backend is test-only and makes no
  durability promise; tests use it to check that replies wait for the
  commit, not that data survives a crash.

## Consequences

- Client-visible guarantees are exactly the database's guarantees, no matter
  how the broker is structured internally.
- Confirm and transaction latency is at least one database commit. Group
  commit is the main lever for throughput.
- A slow or unavailable database slows down or stops confirms. This shows up
  as backpressure (ADR 0002), not as false acknowledgements.
- After a crash, all promised data is in the database; nothing needs to be
  recovered from broker memory.
- Clients may see duplicates after failures and must be idempotent, which
  AMQP at-least-once semantics already require.
