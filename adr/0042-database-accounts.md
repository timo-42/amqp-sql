# ADR 0042 – Database accounts and asynchronous password checks

- **Status** Proposed
- **Date** 2026-12-20
- **Extended by** [ADR 0043](0043-active-grant-revocation.md) for active sessions and grant revisions.

## Decision

Schema 24 adds unique account names, salts, verifiers and explicit
account-to-vhost grants. A new account has no grants. The first grant
supported by the CLI and the wire paths permits all broker operations
on the root vhost `/`. Removing an account cascades to its grants.
Rotation keeps the account ID and grants, with a new random salt.
Account names are case-sensitive UTF-8. Generated IDs never cycle and
fit the protocol access interface. Zero is reserved for authentication
failure.

Use `serve --postgres --accounts` on loopback. PLAIN carries the
password over the connection, so a non-loopback bind fails startup.
Test mode is mutually exclusive with accounts. Without either option
the broker continues to deny logins. A grant is checked on login.
Existing sessions retain access until they disconnect. Resource-specific
permissions, topic permissions, user tags, other vhosts, active session
revocation, TLS and certificate authentication remain open.

## Storage and administration

The offline CLI reads one password line from a pipe or file under a
ten second deadline. It rejects terminals, zero bytes, invalid UTF-8
and passwords outside 1–255 bytes. It uses a 16-byte OS-generated salt
and computes a 32-byte Argon2id version 19 verifier locally with 19 MiB,
two iterations and one lane. These parameters follow the
[OWASP Password Storage Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html).
They are fixed for schema 24. A future parameter change needs a versioned
migration and a strategy for upgrading existing credentials.

Only hex-encoded fields enter COPY data on the bounded psql pipe. The
password never enters an argument, SQL string or database column.
Run these commands as the schema owner. They check the schema version,
require fsync, enforce synchronous commit and report success only after
the transaction completes. An ambiguous process outcome is reported
as unconfirmed. The CLI does not echo database diagnostics that could
contain credential material.

## Handshake

The shared admission limits in ADR 0041 apply before credential lookup.
Use the existing wire decoders for both protocol versions. An indexed
parameterized lookup sends only the username. An unknown or ungranted
account yields a dummy row with the same shape. A worker runs the same
Argon2id computation for every such row. The AMQP loop tries eight
preallocated mailboxes without blocking. The worker reuses a single
startup-allocated scratch arena and clears it after each check. No
database transaction spans the computation.

For every outcome, fetch the current grant and verifier again. Compare
the derived bytes using a constant-time equality operation and require
the original nonzero account ID. The second query's snapshot defines
the grant used by that login. Neither protocol can succeed before the
second query completes. All work retains the connection generation and
original SASL deadline. Overload, invalid database rows, expired work
and database errors fail closed. Credential failures retain the normal
delayed SASL failure reply. In-flight password checks can outlive a peer
disconnect, but their results cannot affect a new occupant of its slot.

## Verification

The local PostgreSQL tests cover grant, rotation, deletion, restart,
both protocols, changed grants during verification, database lock
timeout, slot reuse and continued publishing. Unit and property tests
cover an independent Argon2id vector, bounded mailboxes, expiry,
credential framing, duplicate rows and invalid IDs. The credentials fuzz
target and benchmarks exercise both wire extractors and the lookup row.
