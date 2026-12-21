# ADR 0064 – Exact subject filters on queue sources

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Accept one exact subject expression on a classic FIFO queue source.
The [Apache Qpid Broker-J AMQP 1.0 source](https://repo.maven.apache.org/maven2/org/apache/qpid/qpid-broker-plugins-amqp-1-0-protocol/9.2.0/qpid-broker-plugins-amqp-1-0-protocol-9.2.0-sources.jar)
defines the descriptor in ExactSubjectFilterConstructor. Accept
`apache.org:legacy-amqp-direct-binding:string` or `0x0000468c00000000`.
Echo the negotiated filter with the same symbol key and numeric descriptor
only after registration commits. Limit the key to 64 bytes and the UTF-8
value to 255 bytes. An empty value is an exact match for the empty subject.
Reject other filter sets, direct reply, management, priority and quorum
sources with filters. A receiver must never silently lose its filter.

Schema 40 stores the expression on the registration. Match the original
subject from [ADR 0063](0063-message-addresses.md), falling back to
the stored routing key when the subject is absent. Read only the bounded
Basic header table and skip compound fields by their encoded length.
Use byte equality. Do not treat wildcards as patterns.

## Dispatch

Use the [queue dispatcher](0010-postgresql-usage-invariants.md) and its
existing lease and settlement protocol. Probe for matches before taking
a write lock on an idle subscription. Under the dispatch lock, exclude
unmatched consumers from competing priority and round-robin selection.
Preserve the single active consumer rule. Recheck eligibility after lease
recovery and expiry, using the chosen entry's own expiry for delivery.

Examine the first 256 ready entries in sequence order across the two
indexed ranges of returned messages and unread log entries. A miss in
a longer queue detaches the link with `amqp:resource-limit-exceeded`.
A miss in a shorter queue leaves the receiver waiting or drains its credit.
This bound limits the number of skipped entries to 255 per FIFO queue.

When advancing the cursor to a match, preserve earlier unread entries
in the existing outstanding index with no delivery ID and `unseen=true`.
They still count as ready and retain their original ordering, expiry,
partition pins and bytes. Their first claim clears the marker and reports
zero prior deliveries. Real returns continue to count against the configured
retry budget. Cursor changes, skipped entries and claims commit together.
No update or deletion of immutable log rows is needed.

## Verification

Exercise both descriptor encodings, limits and filter echo in the protocol
model, fuzz corpus and benchmark. PostgreSQL tests cover rollback at the
window boundary, out-of-order expiry, release, competition, first delivery
after restart, and link-local failure without consuming unmatched messages.
