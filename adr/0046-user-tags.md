# ADR 0046 – User tags and account inspection

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Schema 28 stores tags on each PostgreSQL user. Existing and newly
created accounts start with an empty set. Tags are case-sensitive
metadata for administrators. They grant no AMQP privileges, including
when named `administrator`. AMQP authorization continues to require
a vhost grant and the resource and topic checks in
[ADR 0044](0044-resource-permissions.md) and
[ADR 0045](0045-topic-permissions.md).

The offline CLI replaces the complete set in one committed update.
Omitting the tag arguments clears the set. Accept up to 32 arguments
of 1–64 UTF-8 bytes each, excluding control characters. Sort by UTF-8
bytes and deduplicate. A database constraint checks shape, count,
lengths, control characters, ordering and uniqueness. Updates to tags
leave the password verifier, grant revisions and live sessions alone.
Password rotation and vhost grant changes preserve tags. Deletion of
the account removes them.

`show-user` and `list-users` run read-only transactions and return only
names and tags. A listing reads up to 65 index entries in username order
and emits at most 64 user objects and a continuation cursor. Pass the
last returned name as the exclusive lower bound for the next page.
Each page has its own snapshot. Deleting the cursor account cannot
skip the next account. Concurrent inserts before the cursor will
appear on a new traversal.

## Verification

PostgreSQL tests exercise upgrade from schema 27, rollback, direct
insertion of invalid arrays and migration replay. CLI tests cover
quoted and Unicode names, invalid input, duplicates, clearing tags,
account deletion and pagination across a deleted cursor. Wire tests
verify that tags neither enable login nor bypass a denied operation
and that a tag change does not revoke a live session.
