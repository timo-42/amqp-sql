# ADR 0014: Observability: a read-only `/metrics` endpoint; trace context is propagated, not emitted

- **Status:** Accepted
- **Date:** 2026-12-19
- **Amends:** [ADR 0001](0001-amqp-broker-backed-by-sql.md) ("AMQP is the only
  external interface") with one read-only HTTP listener for observability
- **Resolves:** the open question on metrics and readiness in
  [ADR 0013](0013-operations-and-linux-runtime.md)

## Context

The stability ADRs (0006–0013) require dozens of signals to be visible:
backpressure, shed load, retries, message age, XID age, dead tuples, dropped
logs, certificate expiry. Operators need them in their existing monitoring
stack, which today means Prometheus or an OpenTelemetry Collector.

- **Prometheus pull.** Prometheus scrapes a `/metrics` endpoint in the
  Prometheus text format or OpenMetrics
  ([exposition formats](https://prometheus.io/docs/instrumenting/exposition_formats/),
  [OpenMetrics](https://github.com/prometheus/OpenMetrics/blob/main/specification/OpenMetrics.md)).
- **OpenTelemetry.** The OpenTelemetry Collector scrapes the same endpoint
  with its Prometheus receiver
  ([receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/receiver/prometheusreceiver)),
  so one endpoint serves both ecosystems.
- **Push (OTLP).** Pushing OTLP from the broker instead would need protobuf
  encoding, an HTTP/gRPC client and retry buffering inside the broker. Under
  [ADR 0002](0002-static-memory-allocation.md) that is a lot of extra code
  and memory, and it adds yet another outgoing dependency that can stall.
- **Prior art.** RabbitMQ serves `/metrics` from its built-in Prometheus
  plugin on a separate port (15692), apart from the management API
  ([RabbitMQ Prometheus](https://www.rabbitmq.com/docs/prometheus)).
- **Health checks** (ADR 0013 L13/L14) need an endpoint an orchestrator
  can probe. Kubernetes probes speak HTTP or TCP.

### Do traces make sense?

- **Context propagation does.** OpenTelemetry's messaging conventions put the
  producer's trace context (`traceparent`, `tracestate`) into the message
  itself, so the consumer's span links back to the producer's
  ([messaging spans](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/)).
  AMQP client instrumentations already do this through message headers
  (0-9-1) or application properties (1.0). The trace context is part of the
  message, and the broker must carry it end to end.
- **Spans emitted by the broker mostly do not.**
  - One span per publish and delivery is a high-volume stream. It needs
    sampling, buffering and an exporter, and so runs into the same ADR 0002
    and outgoing-dependency problems as OTLP metrics.
  - Its main value would be to show time spent *inside* the broker (route,
    commit, wait in queue). Latency histograms and message-age metrics cover
    that in aggregate.
  - RabbitMQ does not emit spans either. Tracing systems already show the
    gap between the producer's send span and the consumer's receive span.
- **Exemplars bridge the two.** OpenMetrics exemplars attach a trace id to a
  histogram bucket. A slow commit or a long queue wait can then point to one
  concrete trace without the broker exporting any span.

## Decision

**The broker serves a read-only HTTP listener, on a port separate from AMQP,
with three paths: `/metrics` (OpenMetrics / Prometheus text format, scraped
by Prometheus or the OpenTelemetry Collector), `/health/live` and
`/health/ready`. There is no other HTTP, and nothing on it can change
state. The broker emits no spans. It propagates W3C trace context unchanged
through every message, including across protocol conversion, and attaches
trace ids from sampled messages to latency histograms as exemplars.**

### Invariants

| ID | Invariant | Verified by |
|---|---|---|
| M1 | **Read-only and minimal.** The observability listener answers `GET` (and `HEAD`) on `/metrics`, `/health/live` and `/health/ready`. Everything else gets `404`/`405`. No endpoint changes broker state, and no management API is added. Administration stays in the CLI (ADR 0001). | integration test of the routes; fuzz target for its request parser (ADR 0009 I1) |
| M2 | **Separate and isolated.** The listener is on its own port (default `15692`, like RabbitMQ), with its own small fixed pool of connections and buffers (ADR 0002), served by its own thread. A slow or hostile scraper can never take capacity from AMQP traffic, and AMQP overload can never stop `/metrics` or `/health/live` from answering. | test: flood AMQP; scrape still answers. Flood the HTTP port; AMQP p99 unchanged |
| M3 | **Bounded rendering.** `/metrics` is rendered from the fixed counter and histogram arrays (ADR 0013 L16) into a preallocated buffer in chunks, with no allocation and no database query in the request. Database-derived metrics (XID age, dead tuples, …) are collected by a background task on a fixed interval and read from memory. | allocator guard in tests; scrape time stays constant as the database slows down |
| M4 | **Bounded cardinality.** Per-queue, per-vhost and per-connection series have a configured cap. Above it, the remainder is aggregated into an `other` series and the overflow is counted. Labels never contain message data. | test with more queues than the cap |
| M5 | **Health semantics follow ADR 0013.** `/health/live` reports event-loop progress only (L13) and never depends on PostgreSQL. `/health/ready` reports startup complete, database reachable, and not shutting down (L11, L14). | tests: stop PostgreSQL → live stays 200, ready goes 503; SIGTERM → ready goes 503 first |
| M6 | **Can be restricted or turned off.** The bind address is configurable, and so is turning the listener off. TLS for it is optional, with the same certificate handling as AMQP (L18). Metrics expose names of vhosts and queues, so the documentation says not to expose the port publicly. | configuration tests |
| M7 | **Trace context is carried unchanged.** `traceparent` and `tracestate` in 0-9-1 headers or 1.0 application properties are stored and delivered byte for byte. When a message crosses protocols, they are mapped to the receiving protocol's equivalent field. Dead-lettering and requeueing keep them. | conformance test: publish with trace context over each protocol, consume over both, compare |
| M8 | **Exemplars, not spans.** For a sampled fraction of messages that carry `traceparent`, the trace id is attached as an OpenMetrics exemplar to the publish-to-commit, publish-to-confirm and queue-wait latency histograms. Exemplars are held in fixed per-bucket slots (latest wins). | test: scrape shows an exemplar with the published trace id |
| M9 | **Metric names follow conventions.** Names use the Prometheus/OpenMetrics conventions (units in the name, `_total` for counters). Where OpenTelemetry semantic conventions define a name for something we expose, we use it. | lint of the exposition output (`promtool check metrics`) in CI |

## Consequences

- Operators plug the broker into Prometheus or an OpenTelemetry Collector
  without extra exporters or sidecars, and Kubernetes probes work directly.
- ADR 0001's "AMQP is the only external interface" now has one exception: a
  read-only observability port. The broker still has no HTTP management API.
- We write a tiny HTTP/1.1 server (GET only, fixed buffers). Its parser is
  untrusted input like any other and gets fuzzed.
- Users who want broker-internal spans do not get them. If real demand
  appears, optional span export can be added later as its own ADR, with
  sampling and a bounded export buffer under ADR 0002.

## Open questions

- Whether to mirror RabbitMQ's Prometheus metric names, so existing
  RabbitMQ Grafana dashboards work with little change, or use our own names.
- Exemplar sampling rate and whether exemplars should be turned on by
  default.
- Whether OTLP push is worth adding later for environments without a scraper.
