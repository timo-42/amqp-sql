# ADR 0045 – Topic permissions

- **Status** Proposed
- **Date** 2026-12-20

## Decision

An existing vhost grant may have an additional pair of write and read
expressions for each named exchange. Match exchange names exactly.
Rules can precede declaration and survive deletion and recreation.
They apply to the name regardless of the exchange kind. This keeps
authorization independent of concurrent topology changes. Root vhost
access and [resource permissions](0044-resource-permissions.md) remain
prerequisites. No matching topic rule means no additional restriction.

Schema 27 adds a JSONB object to each grant. Each entry contains both
source expressions and the hex encoding of two length-prefixed programs
compiled by the offline CLI. A stored generated column serializes a
two-byte rule count followed by exchange names and program pairs sorted
by UTF-8 bytes. Each name and program has a big-endian u16 length.
The empty policy is a zero count. The source object is limited to 64 KiB
of JSON text, the binary snapshot to 16 KiB, and the count to 16 rules.
The broker reserves one snapshot and offset table per connection and
database slot. It validates counts, ordering, unique nonempty names,
table bounds and transitions before installing a grant. A malformed
snapshot fails authentication.

Changing the binary snapshot rotates the grant revision in the same
transaction. The normal [revalidation rules](0043-active-grant-revocation.md)
apply across broker instances. Replacing resource expressions preserves
topic restrictions. Removing the vhost grant removes its rules.
The read-only CLI query returns one user's resource and topic patterns
as JSON. Only source expressions, user, vhost and grant status are selected.

## Enforcement

- For queue and exchange bindings and unbindings, check the read
  expression on the source exchange against the supplied binding key.
  Wildcards in the binding are literal bytes for this check.
- Before a client publish enters routing or transaction staging, require
  every routing key to match the write expression. Include hidden BCC
  keys, visible CC keys and AMQP 1.0 x-cc annotations. A single denied
  key rejects the complete delivery. The rule applies at client ingress.
  Internal forwarding does not evaluate a second grant.
- For AMQP 1.0, check a fixed exchange key at attach and evaluate the
  actual key, including a subject-derived key, at transfer. Queue links
  also require write permission for each x-cc destination queue.
- Deny with channel error 403 or detach the offending AMQP 1.0 link
  with amqp:unauthorized-access. Release partial storage, restore the
  session window and mark the affected local transaction for rollback.

## Verification

PostgreSQL and wire tests cover upgrades, rollback, capacity, grant
revision changes, inspection, binding wildcards, distribution keys,
transaction failure and continued use of other channels and links.
Property tests and the permissions fuzz target cover malformed and
truncated programs, atomic replacement and all-key decisions. The
permissions benchmark includes one key and the full 17-key case.
