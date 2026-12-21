# ADR 0116 – Stream retention policies

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Schema 63 adds a separate `streams` scope to the offline commands and
definitions transfer. Follow [stream retention](https://www.rabbitmq.com/docs/streams#retention)
and the [operator policy validators](https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbit/src/rabbit_policies.erl).
For each vhost choose one matching regular and one matching operator policy,
ordered by descending priority then ascending bytewise name. A regular
policy replaces the declared age or body-byte limit for each field it
supplies. An operator byte cap can only reduce the resulting limit.
Keep declaration bytes intact for equivalence and export.

Serialize policy edits with queue creation using the vhost lock and with
append and consumption using dispatch locks in queue ID order. Bound each
vhost to 64 stream policies across both kinds. Reject edits over 4096 queues.
Initialize body accounting at declaration. Existing uncapped streams use
the bounded initial count from ADR 0059 when first capped.

Derive deadlines from immutable append times and the current age limit.
Refresh the head deadline after byte eviction, age changes and cursor
advancement. Before extending or removing an age limit, remove any prefix
already due under the old limit, up to 256 records. Roll back the policy
transaction if that budget is exhausted and further records are due.
A shorter age starts one pass of up to 64 expirations. Subsequent reads
and maintenance continue expiry. Check each record against the current
age on read even while expiry is catching up. Retention never rewinds
the cursor or changes a reader's outstanding settlements.

## Verification

Compare randomized appends and policy changes with a retained suffix
model. Exercise precedence, vhost isolation, expiry under both shorter
and longer limits, legacy byte initialization, eviction rollback, live
administration, definitions transfer and replay after restart. Reuse
the bounded interval parser and compiled policy matcher.
