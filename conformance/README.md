# Conformance

Upstream test suites prove that the broker speaks AMQP 0-9-1 and 1.0
correctly ([ADR 0004](../adr/0004-upstream-conformance-tests.md)). The
[Conformance workflow](../.github/workflows/conformance.yml) runs every suite
against two targets:

- `amqp-sql`, the broker from this repository (debug build, so the
  allocator guard from ADR 0002 aborts on any allocation after startup);
- `rabbitmq`, the pinned RabbitMQ reference (`rabbitmq:4.2`).

## Suites

| Suite | Protocol | Upstream (pinned) | What runs |
|---|---|---|---|
| `omq` | 0-9-1, 1.0, both directions | [rabbitmq/omq](https://github.com/rabbitmq/omq) `v0.60.3` | 8 scenarios: {0-9-1, 1.0} → {0-9-1, 1.0} × {classic, quorum}, 1000 confirmed messages each, gap and out-of-order detection ([`omq_scenarios.py`](omq_scenarios.py)) |
| `pika` | 0-9-1 | [pika/pika](https://github.com/pika/pika) `1.5.2` | `tests/acceptance` minus broker-free and TLS files |
| `amqplib` | 0-9-1 | [amqp-node/amqplib](https://github.com/amqp-node/amqplib) `v2.4.4` | `channel_api`, `callback_api`, `connect` tests |
| `java-client` | 0-9-1 | [rabbitmq/rabbitmq-java-client](https://github.com/rabbitmq/rabbitmq-java-client) `v5.38.0` | functional and server test classes that need no `rabbitmqctl`, TLS or cluster |
| `qpid-interop-test` | 1.0 | [apache/qpid-interop-test](https://github.com/apache/qpid-interop-test) `b8b89ad` (QIT 2.0) | AMQP types across Python Proton, C++ Proton and Rhea; headers; JMS emulation; large content |
| `qpid-broker-j-amqp10` | 1.0 | [apache/qpid-broker-j](https://github.com/apache/qpid-broker-j) `10.1.1` | `protocol-tests-amqp-1-0` against an external broker, with [one patch](patches/qpid-broker-j-brokerspecific-skip.patch) and [excludes](qpid-broker-j-amqp10-excludes.txt) |

Not wired yet: Broker-J `protocol-tests-amqp-0-8` (needs our own 0-9-1
`BrokerAdmin`, ~100 lines), and the QIT .NET / ProtonJ2 / Qpid JMS shims.

## The metric

[`report.py`](report.py) reads the JUnit XML of every job and reports, per
suite, how many tests pass on `amqp-sql` next to the RabbitMQ reference. The
table is in the summary of the `report` job; the raw numbers are in the
`conformance-metric` artifact.

| Job | Fails when | Use |
|---|---|---|
| `report` | never | the metric |
| `ratchet` | a suite passes fewer tests than [`baseline.json`](baseline.json) | make this a required check |
| `complete` | any non-excluded test fails on `amqp-sql` | expected to fail until the broker is complete |

**Raising the baseline:** when the `ratchet` job prints "Conformance
improved", commit the JSON it prints as `baseline.json` in the same PR. The
baseline only goes up.

## Excluding a test

Add it to [`exclusions.toml`](exclusions.toml) with one of the reasons ADR
0004 allows (`out-of-scope`, `intentional-limit`, `reference-fails`,
`known-bug` + issue). Excluded failures are counted separately and do not
lower the pass rate. Tests failing on the RabbitMQ reference are listed in
the report as candidates for `reference-fails`.

## Running locally

```sh
cargo run -p amqp-sql -- serve --listen '[::]:5672' &
conformance/omq_scenarios.py ./omq results/omq--amqp-sql.xml --timeout 10
conformance/report.py results
```

## What the suites expect from the broker

Collected while wiring the suites; useful when implementing:

- listen on IPv4 and IPv6 (pika uses `127.0.0.1`, amqplib `::1`);
- 0-9-1 server properties `version` (RabbitMQ-like, e.g. `4.2.0`; the Java
  client fails every test without it), `product`, `platform` and the usual
  RabbitMQ `capabilities`;
- SASL `PLAIN`, `AMQPLAIN`, `ANONYMOUS`; `connection.update-secret`;
- AMQP 1.0 `/management` node (RabbitMQ management v2) for queue
  declaration by omq;
- AMQP 1.0 attach to an unknown plain address auto-creates a queue that
  keeps messages after the sender detaches (QIT, Broker-J), i.e. RabbitMQ's
  v1 address behaviour in addition to the v2 `/queues/...` format;
- `x-*` keys map between 0-9-1 headers and 1.0 message annotations (omq
  cross-protocol gap detection relies on it).
