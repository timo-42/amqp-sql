# ADR 0062 – Typed AMQP message and correlation identifiers

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [ADR 0022](0022-message-properties.md) with one reversible encoding
for both ID fields. A Basic responder can copy the request's message ID
to its reply's correlation ID without knowing the original AMQP type.
Use the existing Basic short strings in the shared store. This keeps ID
metadata out of header matching and requires no schema migration.

| AMQP 1.0 type | Basic short string |
|---|---|
| ulong | `AMQP_ULONG:` followed by unsigned decimal without leading zeroes |
| uuid | `AMQP_UUID:` followed by uppercase hexadecimal in groups of 8, 4, 4, 4 and 12 digits separated by hyphens |
| binary | `AMQP_BINARY:` followed by two uppercase hexadecimal digits per byte |
| string | Unchanged unless it starts with one of these three prefixes or `AMQP_STRING:`, in which case prepend `AMQP_STRING:` once |

On AMQP 1.0 delivery, accept either case for hexadecimal digits. Remove
one escape only when followed by a reserved prefix. Interpret malformed
numeric, binary or UUID spellings as ordinary UTF-8 strings. Existing
Basic IDs matching a valid reserved spelling acquire the corresponding
type on AMQP 1.0 delivery. Basic clients needing those literal strings
should apply the same escape.

Reject identifiers whose encoded form exceeds 255 bytes before enqueue.
This permits 121 binary bytes, 243 bytes of escaped text or 255 bytes
of ordinary text. The total Basic property budget still applies.
Management link correlation uses its own native AMQP encoding.
