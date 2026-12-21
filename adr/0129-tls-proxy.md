# ADR 0129 – TLS termination for account listeners

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Use the external termination option in [ADR 0002](0002-static-memory-allocation.md).
Run a dedicated HAProxy service on the broker host. It owns the certificate,
key, TLS sessions, handshake budget and reloads. The broker keeps its allocator
guard active. Both protocol versions share the encrypted port and continue
using [database accounts](0042-database-accounts.md). Direct account TCP
listeners remain loopback-only.

## Operation

Use [the HAProxy configuration](../deploy/haproxy.cfg) with HAProxy 3.4,
a certificate chain and matching private key in /etc/haproxy/amqps.pem.
Restrict key reads to the proxy service. Check the configuration with
`haproxy -c -f /etc/haproxy/haproxy.cfg` before starting or reloading.
Clients must verify the server certificate and name. The sample listens
on port 5671 and uses a ten-second TLS handshake deadline. Configure
heartbeats below the two-minute idle timeout and tune the proxy connection
caps for the broker pool.

Give the proxy its own unprivileged UID. Use a supervisor-managed directory
such as systemd RuntimeDirectory=amqp-sql with RuntimeDirectoryMode=0750,
owned by the broker with a group shared only with the proxy. Use UMask=0007
on the broker so that the proxy can connect. Keep every ancestor under
trusted control. The broker rejects a symlink or group/other writable socket
directory. It never unlinks a preexisting path. Have the supervisor remove
the directory on stop, including after a crash, before restarting the broker.

After migrating the database and configuring accounts and permissions, start
the broker with its usual PostgreSQL environment. For a service account
named amqp-proxy the command is

```sh
amqp-sql serve --postgres --accounts \
  --tls-proxy "$(id -u amqp-proxy):/run/amqp-sql/amqps.sock"
```

This listener excludes --listen and test guests. Run one socket per vhost.
The hop over the Unix socket carries plaintext credentials and message bodies.
The proxy UID is trusted to assert TLS and the original source address. Never
share it with untrusted clients or configure the frontend to accept forwarding
headers from clients.

## Protocol and limits

Check SO_PEERCRED before reading. Require [PROXY v2](https://www.haproxy.org/download/3.2/doc/proxy-protocol.txt)
PROXY command, TCP over IPv4 or IPv6, one SSL TLV with the client SSL flag
and one TLSv1.2 or TLSv1.3 version attribute. Read at most 512 bytes into
the existing frame buffer, without consuming the AMQP header. Count pending
headers against concurrent handshake capacity. Move each valid header to
the canonical source IP bucket before processing AMQP. The forwarding and
AMQP headers share one ten-second deadline. Every failure closes that socket.

Certificate attributes confer no account identity. SASL EXTERNAL, in-process
TLS and the AMQP 1.0 TLS upgrade header remain open.

## Verification

Run `python3 conformance/tls_proxy.py target/debug/amqp-sql -v` with the
postgres_queues.py environment, OpenSSL and HAProxy 3.4. The suite creates
temporary databases and a one-day local certificate. It checks client trust,
both TLS versions, wrong passwords, both handshake deadlines, UID filtering,
capacity, and a confirmed cross-protocol delivery. The proxy decoder has
property tests, a fuzz target and a Callgrind benchmark.
