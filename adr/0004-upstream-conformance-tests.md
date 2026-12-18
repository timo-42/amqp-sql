# ADR 0004: Prove conformance with multiple upstream test suites

- **Status:** Accepted
- **Date:** 2026-12-18

## Context

ADR 0001 promises a full AMQP 0-9-1 and AMQP 1.0 broker that existing clients
use unchanged. Tests we write ourselves only check our own reading of the
specs: if we misread the spec, our tests share the misreading. Real clients
depend on behaviour the specs leave open, which only shows up when those
clients are run against us.

Several independent projects already publish test suites and test tools that
run against a live broker. Each covers a different slice; none covers
everything.

## Decision

**Conformance is proven by upstream test suites, not by our own tests alone.
Every protocol is covered by several independent upstream suites, and all of
them run in CI against the broker.**

Our own tests cover internals and fill gaps the upstream suites leave, but
they never replace an upstream suite.

### Suites

| Layer | Suite | Protocols | What it proves | Integration |
|---|---|---|---|---|
| Frame-level conformance | [Apache Qpid Broker-J protocol tests](https://github.com/apache/qpid-broker-j) | 0-9-1, 1.0 | correct replies to raw protocol frames, including error cases | needs adapting: the tests assume Broker-J behaviour and an external-broker admin ([QPID-8349](https://issues.apache.org/jira/browse/QPID-8349), [QPID-8350](https://issues.apache.org/jira/browse/QPID-8350)); fixes go upstream where possible |
| Client interoperability | [Apache Qpid Interop Test](https://qpid.apache.org/components/interop-test) | 1.0 | messages of all AMQP types and large content pass unchanged between different 1.0 clients (Proton C++/Python, Qpid JMS, …) via our broker | runs against any 1.0 broker |
| Client test suites | [RabbitMQ Java client](https://github.com/rabbitmq/rabbitmq-java-client) functional and server tests | 0-9-1 | behaviour real clients rely on (RabbitMQ extensions, confirms, recovery) | runs against a broker on `localhost:5672`; tests needing `rabbitmqctl` or a RabbitMQ cluster are excluded or adapted |
| Client test suites | integration tests of other widely used clients (e.g. pika, amqplib, Qpid Proton, RabbitMQ AMQP 1.0 clients) | 0-9-1, 1.0 | compatibility across languages and client designs | each to be evaluated; added when it can target an external broker |
| Load, cross-protocol and message integrity | [RabbitMQ omq](https://github.com/rabbitmq/omq) | 0-9-1, 1.0 (cross-protocol) | no gaps and no reordering (`--detect-gaps-in-messages`, `--detect-out-of-order-messages`) under load, across protocol pairs, and while the broker or database is killed | runs against any broker; uses the RabbitMQ AMQP 1.0 address format we adopted |

Every protocol must stay covered by at least two of these suites. Adding or
replacing a suite needs an update to this ADR.

### How they run

- **Pinned versions**: each suite is pinned to an exact upstream release or
  commit and updated deliberately, so CI results only change when we change.
- **Against the real configuration**: the PostgreSQL backend with the
  aborting allocator from [ADR 0002](0002-static-memory-allocation.md). A
  suite passing while the broker allocates counts as a failure.
- **Fault injection**: `omq` runs with publisher confirms while the broker
  process and the database connection are killed and restored. Any gap in a
  confirmed sequence violates [ADR 0003](0003-acknowledge-only-committed-state.md).
- **RabbitMQ as reference**: the same pinned suites also run against a
  pinned RabbitMQ release. A test that fails on RabbitMQ is excluded with
  that reason; otherwise RabbitMQ's behaviour is the expected behaviour where
  the specs leave room.
- **Explicit exclusions**: every excluded or adapted test is listed in a
  checked-in file with a reason, which must be one of:
  - out of scope per ADR 0001 (HTTP management API, MQTT/STOMP, Erlang
    clustering, `rabbitmqctl`),
  - an intentional limit per ADR 0002 (e.g. a message above
    `max_message_size`),
  - fails on the RabbitMQ reference too,
  - a known bug, with a linked issue.

  Anything not listed must pass. The list is reviewed like code; it shrinks
  over time and is never used to hide a regression.
- **Upstream first**: when a suite needs changes to run against a
  non-reference broker, we contribute them upstream and carry a local patch
  only until it is merged.

## Consequences

- "Full AMQP" has a measurable meaning: the pass rate of named upstream
  suites, with every exception written down.
- Misreadings of the specs are caught by tests written by other people.
- CI needs the toolchains of several suites (at least Java, Python and Go)
  and a RabbitMQ reference broker; this is heavier than a single-language
  test setup and is best run in containers.
- Adapting the Broker-J protocol tests is real work and may require
  maintaining patches for a while.
- Upstream suites change; pinning keeps CI stable, at the cost of regularly
  scheduled updates.
