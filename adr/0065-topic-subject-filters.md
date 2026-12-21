# ADR 0065 – Topic subject filters

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Extend [ADR 0064](0064-exact-subject-filters.md) to accept a single topic
filter on a classic FIFO source. The [Qpid Broker-J AMQP 1.0 sources](https://repo.maven.apache.org/maven2/org/apache/qpid/qpid-broker-plugins-amqp-1-0-protocol/9.2.0/qpid-broker-plugins-amqp-1-0-protocol-9.2.0-sources.jar)
define `apache.org:legacy-amqp-topic-binding:string` and
`0x0000468c00000001` in MatchingSubjectFilterConstructor. Preserve the
filter name, expression and negotiated kind on Attach. Schema 41 defaults
existing registrations to literal equality, even for strings containing
wildcards.

Use the same word semantics as a topic exchange. A dot separates words,
including empty ones. The empty string has zero words. A whole word
`*` consumes one word and `#` consumes zero or more. All other words
are literal. Compare the original subject or, when absent, the routing
key. Byte escaping before splitting preserves dots, binary routing keys
and embedded zero bytes.

## Bounded selection

PostgreSQL generates a stored program from the subscription kind and
expression. Each of at most 256 pattern words has a state, plus one
accepting state. A 257-bit mask represents all currently reachable states.
The compiled masks identify single-word wildcards, multi-word wildcards
and positions of each literal. Collapsing consecutive hashes makes a
single shift sufficient to take all zero-word transitions.

A consuming transition advances matching literal and single-word states
and retains active hashes. On first reaching the final hash, the remaining
fixed suffix must end at the last input word. Jump to that alignment or
reject if too few words remain. No search backtracks. The topic matcher
examines at most 8192 input bytes per entry, the outbound metadata buffer
size. Larger Basic subjects cause a link-local resource error before claim.
The 256-entry dispatch window from ADR 0064 still applies.

Use the same predicate for idle probes, competing receiver selection
and the final locked claim after expiry and recovery. Materialize the
candidate subjects once for competing receivers. Each subscription
retains its own expression and program.

## Verification

The transport property test exercises both descriptor forms and the
numeric response. The AMQP fuzz corpus and instruction benchmark cover
filtered Attach. The PostgreSQL matcher suite compares random binary and
adversarial inputs with a position-set model and measures full windows.
Proton and Pika tests cover competition, fallback, release, multi-frame
subjects and oversized Basic properties. Storage tests check upgrade and
rollback without changing the meaning of existing exact subscriptions.
