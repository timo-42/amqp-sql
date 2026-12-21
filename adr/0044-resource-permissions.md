# ADR 0044 – Resource permissions

- **Status** Proposed
- **Date** 2026-12-20
- **Extended by** [ADR 0045](0045-topic-permissions.md) for topic permissions.

## Decision

Schema 26 extends the grant in [ADR 0043](0043-active-grant-revocation.md)
with configure, write and read regexes and their compiled tables. Existing
grants keep full access. The offline CLI grants or replaces all three
permissions atomically. Changing the compiled policy rotates the grant
revision in the same transaction. Repeating an identical grant leaves
sessions alone. Only the root vhost is currently selectable. Topic
routing-key restrictions and user tags remain separate work.

Use the Rust regex syntax supported by the dense DFA builder in
`regex-automata`. Search anywhere unless anchored. An empty expression
denies access and `.*` grants it. Reject unsupported patterns, including
backreferences and lookaround. Limit each pattern to 255 UTF-8 bytes and
32 levels of nesting. The offline compiler caps the NFA, DFA and
determinization workspace at 1 MiB each. It traverses at most 255
reachable states, grouping equivalent input bytes. A table must fit
4096 bytes. No runtime regex compilation or heap storage is needed.

Every policy contains three tables prefixed by big-endian u16 lengths.
Unrestricted legacy access uses three complete constant-allow tables. Table tags
0 and 1 are constants. Tag 2 encodes a class count, 256 byte-to-class
entries and dense rows. State zero starts the search. Each row has an
end-of-input result and one next-state byte per class. State 255 accepts
immediately. A format change requires a schema migration.

Each database slot and each connection buffer holds one fixed-capacity
policy (12,294 bytes plus offsets). Validate lengths, shape, classes,
end results and all state references before use. On a committed second
lookup copy the policy only after the credential and revision checks
succeed for the original connection generation. A malformed policy
fails login. Matching scans at most 255 resource bytes once.

## Operations

| Operation | Required access |
|---|---|
| Declare or delete a queue or exchange | Configure on the resource |
| Passive declaration | Any permission on the resource |
| Attach a dead-letter or alternate exchange at declaration | Also read from the resource and write to the forwarding exchange |
| Bind or unbind | Read from source exchange and write to destination queue or exchange |
| Publish over 0-9-1 | Write to exchange, using `amq.default` for the unnamed exchange |
| Consume, get or purge | Read from queue |
| AMQP 1.0 sender or receiver attach | Write to the decoded target or read from the decoded source |

For account sessions generate the actual anonymous queue name before
authorization using 16 bytes of nonblocking Linux randomness. Resolve
empty queue references on the channel before matching. Check links
before lookup or registration. Denials close only the affected channel
(403) or detach the link (`amqp:unauthorized-access`). Existing delivery
and transaction scopes continue to fence settlements.

## Verification

Compare compact regex tables against the original engine with generated
names and expressions. Exercise invalid tables, truncation, long matches
and late mismatches in tests, fuzzing and benchmarks. PostgreSQL tests
cover legacy grants, rollback, repeated and changed permissions, corrupt
policy recovery, generated queues, forwarding, binding and independent
channel and link failures across both protocols.
