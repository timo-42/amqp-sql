# ADR 0117 – Reuse the PostgreSQL publish statement

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Both AMQP protocols execute the same SQL for ordinary publications to
the default exchange. On consecutive executions in a database slot, reuse
the [unnamed prepared statement](https://www.postgresql.org/docs/16/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY).
Send a fresh Bind with all ten binary arguments, Execute and Sync. Expect
BindComplete first. Each publish still needs its own successful commit
before a positive confirmation or disposition. The broker never caches a
routing result, parameter value for a later publication or query result.

A slot carries one request at a time. Every other request, including
maintenance, transaction staging, outcome resolution and reconnect, clears
the reuse flag. A failed operation also clears it.

Reserve 3072 bytes of existing protocol space before a repeated Bind.
Keep the request intact there until BindComplete. A response larger than
the prefix disables retry for that request. If PostgreSQL reports 26000
or 0A000 at Bind, wait for the idle ReadyForQuery that confirms abort.
Prepend the original Parse and resend the same bytes once within the
original deadline. Never replay after BindComplete, on a socket failure
or when the outcome is unknown. See [ADR 0010](0010-postgresql-usage-invariants.md)
and [ADR 0003](0003-acknowledge-only-committed-state.md).

## Verification

Compare the retained packet suffix and reconstructed request with a fresh
encoding for generated binary values. Exercise short outputs, response
ordering, error classification and large packets. A test socket injects
a simple query before a repeated Bind to invalidate PostgreSQL's unnamed
statement. Check that the original body arrives exactly once. A deferred
trigger raises 0A000 after BindComplete and increments a sequence so a
second attempt would be observable. Kill the pool and check replacement
sessions and confirmed messages on either side of the reconnect.
